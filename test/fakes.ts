/**
 * In-memory stand-ins for every external dependency, so the importer tests are deterministic
 * and assert behaviour (inputs -> outputs and side effects), not implementation. Ported from
 * the Absence Line sample and extended for a batch importer.
 *
 * FakeScheduling models the GA connect-scheduling behaviour the importer relies on:
 *   - ClientToken idempotency: same token + same body returns the first TimeOffId; same
 *     token + different body is a ValidationException.
 *   - AUTOMATIC decisions that may stay PENDING for a few reads.
 *   - Overlap with an APPROVED time off for the same user -> REJECTED with
 *     CONFLICTING_TIME_OFF_REQUEST / ERROR, whatever RuleFailureAction says.
 *   - Rule failures (balance, allowance): REJECT -> REJECTED with ERROR; OVERRIDE -> APPROVED
 *     with WARNING; a window wholly in the past -> APPROVED with WARNING.
 */
import type { GetTimeOffResponse } from '@aws-sdk/client-connectscheduling';
import { Readable } from 'node:stream';
import type { Lookups, QueryRunner, Row } from '../src/lib/athena-lookups.js';
import { SHIFT_ACTIVITIES_QUERY, USERS_QUERY } from '../src/lib/athena-lookups.js';
import type { ImportDeps, ImportSettings } from '../src/lib/importer.js';
import type { Ledger, LedgerEntry } from '../src/lib/ledger.js';
import type { LineWriter, ReportStore } from '../src/lib/reports.js';
import type { RetryDeps } from '../src/lib/retry.js';
import type { CreateTimeOffInput, SchedulingApi, TimeOffRef } from '../src/lib/scheduling-client.js';
import { parse } from 'csv-parse/sync';

export const INSTANCE_ID = '11111111-2222-3333-4444-555555555555';
export const OTHER_INSTANCE_ID = '99999999-8888-7777-6666-555555555555';
export const NOW = Date.parse('2026-12-16T09:00:00Z');

const arn = (instance: string, path: string) => `arn:aws:connect:us-east-1:111122223333:instance/${instance}/${path}`;
export const userArn = (id: string, instance = INSTANCE_ID) => arn(instance, `agent/${id}`);
export const activityArn = (id: string, instance = INSTANCE_ID) => arn(instance, `shift-activity/${id}`);

export const VACATION_ARN = activityArn('act-vacation');
export const SICK_ARN = activityArn('act-sick');

export function serviceError(name: string, extra: Record<string, unknown> = {}): Error {
  return Object.assign(new Error(`${name} from fake`), { name, ...extra });
}

/** Data lake rows: agent001..agentNNN plus a few deliberately awkward entries. */
export function dataLake(userCount = 120): { users: Row[]; activities: Row[] } {
  const users: Row[] = [];
  for (let i = 1; i <= userCount; i++) {
    const n = String(i).padStart(3, '0');
    users.push({ user_id: `user-${n}`, user_arn: userArn(`user-${n}`), directory_user_id: `dir-${n}`, agent_username: `agent${n}` });
  }
  users.push(
    // The same user twice (for example two data lake versions): collapsed, not ambiguous.
    { user_id: 'user-001', user_arn: userArn('user-001'), directory_user_id: 'dir-001', agent_username: 'agent001' },
    // Two different users with one username in this instance: ambiguous.
    { user_id: 'user-dup-a', user_arn: userArn('user-dup-a'), directory_user_id: 'x', agent_username: 'shared.name' },
    { user_id: 'user-dup-b', user_arn: userArn('user-dup-b'), directory_user_id: 'y', agent_username: 'Shared.Name' },
    // A user in a different instance sharing the data lake. The real query filters it out by
    // instance_id; this fake returns it anyway so the ARN backstop is exercised.
    { user_id: 'user-other', user_arn: userArn('user-other', OTHER_INSTANCE_ID), directory_user_id: 'z', agent_username: 'other.instance' },
  );
  const activities: Row[] = [
    { shift_activity_arn: VACATION_ARN, shift_activity_name: 'Vacation', shift_activity_version: '3', type: 'LEAVE' },
    { shift_activity_arn: SICK_ARN, shift_activity_name: 'Sick Leave', shift_activity_version: '1', type: 'LEAVE' },
    { shift_activity_arn: activityArn('act-break'), shift_activity_name: 'Break', shift_activity_version: '1', type: 'NON_PRODUCTIVE' },
    // Same name in another instance sharing the data lake: ignored, so Vacation stays unique.
    { shift_activity_arn: activityArn('act-vacation', OTHER_INSTANCE_ID), shift_activity_name: 'Vacation', shift_activity_version: '1', type: 'LEAVE' },
    // Two LEAVE activities with one name in this instance: ambiguous.
    { shift_activity_arn: activityArn('act-annual-a'), shift_activity_name: 'Annual Leave', shift_activity_version: '1', type: 'LEAVE' },
    { shift_activity_arn: activityArn('act-annual-b'), shift_activity_name: 'annual leave', shift_activity_version: '2', type: 'LEAVE' },
  ];
  return { users, activities };
}

/** A QueryRunner that answers the two lookup queries from memory and counts every query. */
export class FakeAthena implements QueryRunner {
  queries: string[] = [];
  parameters: (string[] | undefined)[] = [];
  constructor(private readonly lake = dataLake()) {}
  async run(sql: string, parameters?: string[]): Promise<Row[]> {
    this.queries.push(sql);
    this.parameters.push(parameters);
    if (sql === USERS_QUERY) return this.lake.users;
    if (sql === SHIFT_ACTIVITIES_QUERY) return this.lake.activities;
    throw new Error(`Unexpected query: ${sql}`);
  }
}

interface StoredTimeOff {
  id: string;
  input: CreateTimeOffInput;
  status: string;
  validation: { Code: string; Severity: string }[];
  readsUntilDecided: number;
}

export class FakeScheduling implements SchedulingApi {
  creates: CreateTimeOffInput[] = [];
  gets = 0;
  /** Errors thrown by the next CreateTimeOff calls, in order. */
  createErrors: Error[] = [];
  getErrors: Error[] = [];
  /** How many GetTimeOff reads return PENDING before the decision. */
  pendingReads = 1;
  /** Rule codes that fail for a request (for example an exhausted balance). */
  ruleFailures?: (input: CreateTimeOffInput) => string[];
  private byToken = new Map<string, StoredTimeOff>();
  private byId = new Map<string, StoredTimeOff>();

  constructor(private readonly now: () => number = () => NOW) {}

  /** Seed an existing approved time off for overlap checks. */
  seedApproved(userId: string, startAt: number, endAt: number) {
    const id = `existing-${this.byId.size + 1}`;
    this.byId.set(id, {
      id,
      input: { instanceId: INSTANCE_ID, userId, shiftActivityId: VACATION_ARN, startAt, endAt, clientToken: id, ruleFailureAction: 'REJECT' },
      status: 'APPROVED',
      validation: [],
      readsUntilDecided: 0,
    });
  }

  async createTimeOff(input: CreateTimeOffInput): Promise<string> {
    this.creates.push(input);
    const error = this.createErrors.shift();
    if (error) throw error;
    const earlier = this.byToken.get(input.clientToken);
    if (earlier) {
      if (JSON.stringify(earlier.input) !== JSON.stringify(input)) {
        throw serviceError('ValidationException', { Reason: 'FIELD_VALIDATION_FAILED', FieldList: [{ Name: 'ClientToken' }] });
      }
      return earlier.id;
    }
    const overlaps = [...this.byId.values()].some(
      (t) => t.input.userId === input.userId && t.status === 'APPROVED' && t.input.startAt < input.endAt && input.startAt < t.input.endAt,
    );
    const failures = this.ruleFailures?.(input) ?? [];
    const inPast = input.endAt <= this.now();
    let status = 'APPROVED';
    let validation: { Code: string; Severity: string }[] = [];
    if (overlaps) {
      status = 'REJECTED';
      validation = [{ Code: 'CONFLICTING_TIME_OFF_REQUEST', Severity: 'ERROR' }];
    } else if (failures.length) {
      const soften = input.ruleFailureAction === 'OVERRIDE' || inPast;
      status = soften ? 'APPROVED' : 'REJECTED';
      validation = failures.map((Code) => ({ Code, Severity: soften ? 'WARNING' : 'ERROR' }));
    }
    const stored: StoredTimeOff = { id: `timeoff-${this.byId.size + 1}`, input, status, validation, readsUntilDecided: this.pendingReads };
    this.byToken.set(input.clientToken, stored);
    this.byId.set(stored.id, stored);
    return stored.id;
  }

  async getTimeOff(ref: TimeOffRef): Promise<GetTimeOffResponse> {
    this.gets++;
    const error = this.getErrors.shift();
    if (error) throw error;
    const stored = this.byId.get(ref.timeOffId);
    if (!stored) throw serviceError('ResourceNotFoundException');
    const pending = stored.readsUntilDecided-- > 0;
    return {
      TimeOffId: stored.id,
      UserId: stored.input.userId,
      ShiftActivityId: stored.input.shiftActivityId,
      StartAt: new Date(stored.input.startAt),
      EndAt: new Date(stored.input.endAt),
      Status: (pending ? 'PENDING' : stored.status) as GetTimeOffResponse['Status'],
      ValidationResults: pending ? [] : (stored.validation as GetTimeOffResponse['ValidationResults']),
      CreatedBy: undefined,
      CreatedAt: new Date(0),
      UpdatedAt: new Date(0),
    };
  }

  /** Cancel a time off, as a supervisor would in the admin website. */
  cancel(timeOffId: string) {
    const stored = this.byId.get(timeOffId);
    if (stored) stored.status = 'CANCELLED';
  }

  /** Time offs actually created by the importer (not idempotent repeats, not seeds). */
  get distinctTimeOffs() {
    return new Set([...this.byToken.values()].map((t) => t.id)).size;
  }
  get approvedCount() {
    return [...this.byToken.values()].filter((t) => t.status === 'APPROVED').length;
  }
}

export class FakeLedger implements Ledger {
  readonly enabled = true;
  items = new Map<string, LedgerEntry>();
  async get(rowKey: string) {
    return this.items.get(rowKey);
  }
  async put(entry: LedgerEntry) {
    this.items.set(entry.rowKey, entry);
  }
}

/** Captures every file the importer writes. */
export class MemoryReports implements ReportStore {
  files = new Map<string, string>();
  open(key: string): LineWriter {
    let text = '';
    return {
      write: (line) => {
        text += line;
      },
      close: async () => {
        this.files.set(key, text);
      },
    };
  }
  async putObject(key: string, body: string) {
    this.files.set(key, body);
  }
  /** Parsed CSV rows of the file whose key starts with `prefix`. */
  rows(prefix: string): Record<string, string>[] {
    const key = [...this.files.keys()].find((k) => k.startsWith(prefix) && k.endsWith('.csv'));
    return key ? (parse(this.files.get(key)!, { columns: true }) as Record<string, string>[]) : [];
  }
  summary(): Record<string, unknown> {
    const key = [...this.files.keys()].find((k) => k.endsWith('.summary.json'));
    return JSON.parse(this.files.get(key!)!);
  }
}

/** A clock that only moves when the code sleeps, so retry and poll timing is exact. */
export function fakeTiming(start = NOW): RetryDeps & { sleeps: number[] } {
  let now = start;
  const sleeps: number[] = [];
  return {
    sleeps,
    now: () => now,
    random: () => 0.5,
    sleep: async (ms: number) => {
      sleeps.push(ms);
      now += ms;
    },
  };
}

export const HEADER = 'agent_username,timeoff_activity_name,start_time,end_time,description,client_token';

/** `count` valid rows: agentNNN, Vacation, one non-overlapping day each in 2027. */
export function validLines(count: number, offset = 0): string[] {
  const lines: string[] = [];
  for (let i = 0; i < count; i++) {
    const n = String(((i + offset) % 120) + 1).padStart(3, '0');
    const day = new Date(Date.UTC(2027, 0, 4) + Math.floor((i + offset) / 120) * 86_400_000 * 2);
    const start = day.toISOString().replace('.000Z', 'Z');
    const end = new Date(day.getTime() + 8 * 3_600_000).toISOString().replace('.000Z', 'Z');
    lines.push(`agent${n},Vacation,${start},${end},Migrated from legacy WFM,`);
  }
  return lines;
}

export const csvStream = (lines: string[]) => Readable.from([`${[HEADER, ...lines].join('\n')}\n`]);

export const settings = (overrides: Partial<ImportSettings> = {}): ImportSettings => ({
  instanceId: INSTANCE_ID,
  ruleFailureAction: 'REJECT',
  concurrency: 5,
  poll: { delaysMs: [200, 400, 800], budgetMs: 2_000 },
  retry: { maxAttempts: 5, baseDelayMs: 100, maxDelayMs: 5_000, budgetMs: 20_000 },
  ...overrides,
});

export function deps(overrides: Partial<ImportDeps> & { api: SchedulingApi }): ImportDeps & { reports: MemoryReports } {
  return {
    ledger: new FakeLedger(),
    reports: new MemoryReports(),
    notifier: { notify: async () => undefined },
    timing: fakeTiming(),
    now: () => NOW,
    remainingMs: () => 900_000,
    safetyMarginMs: 60_000,
    ...overrides,
  } as ImportDeps & { reports: MemoryReports };
}

export type { Lookups };
