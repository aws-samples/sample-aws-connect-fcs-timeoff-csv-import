/**
 * Acceptance tests for the import run, one block per PoC acceptance criterion in the spec.
 * Everything runs against in-memory fakes and a fake clock: no network, no real time.
 */
import { Readable } from 'node:stream';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { buildLookups } from '../src/lib/athena-lookups.js';
import { readRows } from '../src/lib/csv.js';
import { runImport, type ImportDeps } from '../src/lib/importer.js';
import { noLedger } from '../src/lib/ledger.js';
import {
  csvStream,
  deps,
  FakeAthena,
  FakeLedger,
  FakeScheduling,
  fakeTiming,
  HEADER,
  INSTANCE_ID,
  MemoryReports,
  serviceError,
  settings,
  SICK_ARN,
  validLines,
} from './fakes.js';

const source = (runId = 'run-1') => ({ bucket: 'import-bucket', key: 'upload/migration.csv', runId });

async function run(lines: string[], d: ImportDeps & { reports: MemoryReports }, athena = new FakeAthena(), overrides = {}) {
  const summary = await runImport(source(), readRows(csvStream(lines)), () => buildLookups(athena, INSTANCE_ID), settings(overrides), d);
  return { summary, results: d.reports.rows('results/'), errors: d.reports.rows('errors/') };
}

beforeEach(() => {
  vi.spyOn(process.stdout, 'write').mockImplementation(() => true);
});

describe('100-row valid CSV', () => {
  it('creates a time off for at least 99% of rows and writes a results manifest', async () => {
    const api = new FakeScheduling();
    const d = deps({ api });
    const { summary, results, errors } = await run(validLines(100), d);

    expect(api.distinctTimeOffs).toBeGreaterThanOrEqual(99);
    expect(summary.counts).toMatchObject({ rows: 100, approved: 100, failed: 0, rejected: 0 });
    expect(summary.outcome).toBe('COMPLETED');
    expect(results).toHaveLength(100);
    expect(results.every((r) => r.status === 'APPROVED' && r.time_off_id!.startsWith('timeoff-'))).toBe(true);
    expect(errors).toEqual([]);
    expect([...d.reports.files.keys()].some((k) => k.startsWith('errors/'))).toBe(false);
    expect(d.reports.summary()).toMatchObject({ outcome: 'COMPLETED', resultsKey: 'results/migration.run-1.csv' });
  });

  it('sends AUTOMATIC-ready bodies: resolved ids, epoch ms, description, REJECT by default', async () => {
    const api = new FakeScheduling();
    await run(validLines(1), deps({ api }));
    expect(api.creates[0]).toMatchObject({
      instanceId: INSTANCE_ID,
      userId: 'user-001',
      shiftActivityId: expect.stringContaining('act-vacation'),
      startAt: Date.parse('2027-01-04T00:00:00Z'),
      endAt: Date.parse('2027-01-04T08:00:00Z'),
      description: 'Migrated from legacy WFM',
      ruleFailureAction: 'REJECT',
    });
    expect(api.creates[0]!.clientToken).toMatch(/^[a-f0-9]{64}$/);
  });
});

describe('bad rows', () => {
  const bad = [
    'nobody.here,Vacation,2027-02-01T09:00:00Z,2027-02-01T17:00:00Z,,', // unknown user
    'agent002,Gardening Leave,2027-02-01T09:00:00Z,2027-02-01T17:00:00Z,,', // unknown activity
    'agent003,Vacation,2027-02-30T09:00:00Z,2027-03-01T17:00:00Z,,', // impossible date
    'agent004,Vacation,2027-02-01T09:00:00,2027-02-01T17:00:00,,', // no UTC offset
    'agent005,Vacation,2027-02-01T17:00:00Z,2027-02-01T09:00:00Z,,', // end before start
    'agent006,Vacation,,2027-02-01T17:00:00Z,,', // missing start
    'agent007,Break,2027-02-01T09:00:00Z,2027-02-01T10:00:00Z,,', // not a time off activity
    'shared.name,Vacation,2027-02-01T09:00:00Z,2027-02-01T17:00:00Z,,', // ambiguous user
    'agent008,Annual Leave,2027-02-01T09:00:00Z,2027-02-01T17:00:00Z,,', // ambiguous activity
    'agent009,Vacation,2029-06-01T09:00:00Z,2029-06-02T09:00:00Z,,', // beyond 24 months
    'agent010,Vacation,2027-03-01T09:00:00Z,2027-03-01T17:00:00Z,,', // overlaps seeded leave
    'other.instance,Vacation,2027-02-01T09:00:00Z,2027-02-01T17:00:00Z,,', // user of another instance
  ];

  it('land in the errors file with a code and reason, and the run still completes', async () => {
    const api = new FakeScheduling();
    api.seedApproved('user-010', Date.parse('2027-03-01T00:00:00Z'), Date.parse('2027-03-02T00:00:00Z'));
    const d = deps({ api });
    const { summary, errors, results } = await run([...validLines(5, 20), ...bad], d);

    expect(summary.outcome).toBe('COMPLETED_WITH_ERRORS');
    expect(summary.counts).toMatchObject({ rows: 17, approved: 5, rejected: 1, failed: 11 });
    expect(results).toHaveLength(17);
    expect(errors.map((e) => e.error_code)).toEqual([
      'UNKNOWN_USER',
      'UNKNOWN_ACTIVITY',
      'INVALID_TIMESTAMP',
      'INVALID_TIMESTAMP',
      'END_NOT_AFTER_START',
      'MISSING_FIELD',
      'NOT_A_TIME_OFF_ACTIVITY',
      'AMBIGUOUS_USER',
      'AMBIGUOUS_ACTIVITY',
      'WINDOW_OUT_OF_RANGE',
      'CONFLICTING_TIME_OFF_REQUEST',
      'UNKNOWN_USER',
    ]);
    expect(errors.every((e) => e.error_reason!.length > 0)).toBe(true);
    // Rows that fail validation or resolution never reach the API.
    expect(api.creates).toHaveLength(6);
    expect(d.reports.summary()).toMatchObject({ errorsKey: 'errors/migration.run-1.csv' });
  });

  it('keeps the original columns first so the errors file can be fixed and uploaded again', async () => {
    const d = deps({ api: new FakeScheduling() });
    const { errors } = await run([bad[0]!], d);
    const text = d.reports.files.get('errors/migration.run-1.csv')!;
    expect(text.split('\n')[0]!.startsWith(HEADER)).toBe(true);
    expect(errors[0]).toMatchObject({ agent_username: 'nobody.here', timeoff_activity_name: 'Vacation', client_token: '', row_number: '1' });
  });

  it('reports a repeated row in the same file instead of filing it twice', async () => {
    const api = new FakeScheduling();
    const line = validLines(1)[0]!;
    const { errors } = await run([line, line.replace('agent001', 'AGENT001')], deps({ api }));
    expect(errors).toEqual([expect.objectContaining({ error_code: 'DUPLICATE_ROW', error_reason: 'Same time off as row 1.' })]);
    expect(api.creates).toHaveLength(1);
  });

  it('fails the run cleanly when the header is missing a required column', async () => {
    const d = deps({ api: new FakeScheduling() });
    const summary = await runImport(
      source(),
      readRows(Readable.from(['user,activity,start_time,end_time\nagent001,Vacation,x,y\n'])),
      () => buildLookups(new FakeAthena(), INSTANCE_ID),
      settings(),
      d,
    );
    expect(summary.outcome).toBe('FAILED');
    expect(summary.fatalError).toContain('agent_username');
    expect(d.reports.summary()).toMatchObject({ outcome: 'FAILED' });
  });
});

describe('ValidationResults codes', () => {
  it('carry through to the errors file on rejection, ERROR codes as error_code', async () => {
    const api = new FakeScheduling();
    api.ruleFailures = (input) => (input.userId === 'user-002' ? ['INSUFFICIENT_USER_TIME_OFF_BALANCE', 'INSUFFICIENT_GROUP_TIME_OFF_ALLOWANCE'] : []);
    const { errors, results } = await run(validLines(3), deps({ api }));

    expect(errors).toEqual([
      expect.objectContaining({
        agent_username: 'agent002',
        error_code: 'INSUFFICIENT_USER_TIME_OFF_BALANCE;INSUFFICIENT_GROUP_TIME_OFF_ALLOWANCE',
        validation_results: 'INSUFFICIENT_USER_TIME_OFF_BALANCE/ERROR;INSUFFICIENT_GROUP_TIME_OFF_ALLOWANCE/ERROR',
      }),
    ]);
    expect(results[1]).toMatchObject({ status: 'REJECTED', time_off_id: expect.stringMatching(/^timeoff-/) });
  });

  it('with OVERRIDE, failed rules become WARNING and approve, but overlaps still reject', async () => {
    const api = new FakeScheduling();
    api.ruleFailures = () => ['INSUFFICIENT_USER_TIME_OFF_BALANCE'];
    api.seedApproved('user-002', Date.parse('2027-01-04T00:00:00Z'), Date.parse('2027-01-05T00:00:00Z'));
    const { summary, errors, results } = await run(validLines(2), deps({ api }), new FakeAthena(), { ruleFailureAction: 'OVERRIDE' });

    expect(api.creates.every((c) => c.ruleFailureAction === 'OVERRIDE')).toBe(true);
    expect(results[0]).toMatchObject({ status: 'APPROVED', validation_results: 'INSUFFICIENT_USER_TIME_OFF_BALANCE/WARNING' });
    expect(errors).toEqual([expect.objectContaining({ error_code: 'CONFLICTING_TIME_OFF_REQUEST' })]);
    expect(summary.ruleFailureAction).toBe('OVERRIDE');
  });

  it('a past window records failed rules as WARNING and is not rejected, even with REJECT', async () => {
    const api = new FakeScheduling();
    api.ruleFailures = () => ['INSUFFICIENT_USER_TIME_OFF_BALANCE'];
    const { results } = await run(['agent001,Vacation,2026-11-02T09:00:00Z,2026-11-02T17:00:00Z,,'], deps({ api }));
    expect(results[0]).toMatchObject({ status: 'APPROVED', validation_results: 'INSUFFICIENT_USER_TIME_OFF_BALANCE/WARNING' });
  });
});

describe('re-uploading the same CSV', () => {
  const file = () => [
    ...validLines(8),
    'nobody.here,Vacation,2027-02-01T09:00:00Z,2027-02-01T17:00:00Z,,',
    'agent050,Sick Leave,2027-03-01T09:00:00Z,2027-03-01T17:00:00Z,,',
  ];

  it('creates no duplicates even without the ledger (ClientToken idempotency)', async () => {
    const api = new FakeScheduling();
    await run(file(), deps({ api, ledger: noLedger }));
    const firstTokens = api.creates.map((c) => c.clientToken);
    const second = await run(file(), deps({ api, ledger: noLedger }));

    expect(api.distinctTimeOffs).toBe(9);
    expect(api.creates.slice(9).map((c) => c.clientToken)).toEqual(firstTokens);
    expect(second.results.filter((r) => r.status === 'APPROVED')).toHaveLength(9);
  });

  it('with the ledger, retries ONLY the previously errored rows', async () => {
    const api = new FakeScheduling();
    const ledger = new FakeLedger();
    // First run: one row throttled past its budget, one rejected for balance.
    api.ruleFailures = (input) => (input.shiftActivityId === SICK_ARN ? ['INSUFFICIENT_USER_TIME_OFF_BALANCE'] : []);
    api.createErrors = [serviceError('ThrottlingException', { RetryAfterSeconds: 30 })];
    const first = await run(file(), deps({ api, ledger }), new FakeAthena(), { concurrency: 1, retry: { maxAttempts: 2, baseDelayMs: 100, maxDelayMs: 5_000, budgetMs: 1_000 } });
    expect(first.summary.counts).toMatchObject({ approved: 7, rejected: 1, failed: 2 });
    const callsAfterFirst = api.creates.length;

    // The balance is topped up, then the same file is uploaded again.
    api.ruleFailures = undefined;
    const second = await run(file(), deps({ api, ledger }));

    const retried = api.creates.slice(callsAfterFirst);
    expect(retried).toHaveLength(2); // the throttled row and the rejected row, nothing else
    expect(second.summary.counts).toMatchObject({ rows: 10, skipped: 7, approved: 2, failed: 1 });
    expect(second.results.filter((r) => r.note === 'ALREADY_IMPORTED')).toHaveLength(7);
    // The rejected row was re-evaluated under a new generation token, so it could be approved.
    const rejectedRow = retried.find((c) => c.shiftActivityId === SICK_ARN)!;
    expect(api.creates.filter((c) => c.shiftActivityId === SICK_ARN).map((c) => c.clientToken)).toHaveLength(2);
    expect(new Set(api.creates.filter((c) => c.shiftActivityId === SICK_ARN).map((c) => c.clientToken)).size).toBe(2);
    expect(rejectedRow).toBeDefined();
    expect(api.distinctTimeOffs).toBe(10); // 9 + the re-evaluated rejection; no duplicates
    expect(ledger.items.size).toBe(9);
    expect([...ledger.items.values()].every((e) => e.status === 'APPROVED')).toBe(true);
  });

  it('reports, and does not re-create, a row whose earlier import was cancelled in Connect', async () => {
    const api = new FakeScheduling();
    await run(validLines(2), deps({ api, ledger: noLedger }));
    api.cancel('timeoff-1');
    const { errors, results } = await run(validLines(2), deps({ api, ledger: noLedger }));

    expect(errors).toEqual([expect.objectContaining({ row_number: '1', error_code: 'TIME_OFF_CANCELLED' })]);
    expect(results[0]).toMatchObject({ status: 'CANCELLED', time_off_id: 'timeoff-1' });
    expect(api.distinctTimeOffs).toBe(2);
  });

  it('a CSV-supplied client_token is used as the ClientToken', async () => {
    const api = new FakeScheduling();
    await run(['agent001,Vacation,2027-01-04T09:00:00Z,2027-01-04T17:00:00Z,,hr-absence-778812'], deps({ api }));
    expect(api.creates[0]!.clientToken).toBe('hr-absence-778812');
  });

  it('with the ledger, a reused client_token with changed dates is reported, not skipped', async () => {
    const api = new FakeScheduling();
    const ledger = new FakeLedger();
    await run(['agent001,Vacation,2027-01-04T09:00:00Z,2027-01-04T17:00:00Z,,hr-1'], deps({ api, ledger }));
    const { errors, summary } = await run(['agent001,Vacation,2027-01-05T09:00:00Z,2027-01-05T17:00:00Z,,hr-1'], deps({ api, ledger }));
    expect(api.creates).toHaveLength(1);
    expect(summary.counts).toMatchObject({ skipped: 0, failed: 1 });
    expect(errors[0]).toMatchObject({ error_code: 'CLIENT_TOKEN_REUSED' });
    // The same row unchanged is still skipped.
    const again = await run(['agent001,Vacation,2027-01-04T09:00:00Z,2027-01-04T17:00:00Z,,hr-1'], deps({ api, ledger }));
    expect(again.summary.counts).toMatchObject({ skipped: 1, failed: 0 });
  });

  it('with the ledger, a rejected row with the same client_token and corrected dates is filed again', async () => {
    const api = new FakeScheduling();
    const ledger = new FakeLedger();
    api.seedApproved('user-001', Date.parse('2027-01-04T00:00:00Z'), Date.parse('2027-01-05T00:00:00Z'));
    const first = await run(['agent001,Vacation,2027-01-04T09:00:00Z,2027-01-04T17:00:00Z,,hr-2'], deps({ api, ledger }));
    expect(first.summary.counts).toMatchObject({ rejected: 1 });
    const fixed = await run(['agent001,Vacation,2027-01-06T09:00:00Z,2027-01-06T17:00:00Z,,hr-2'], deps({ api, ledger }));
    expect(fixed.summary.counts).toMatchObject({ approved: 1, failed: 0 });
  });

  it('a reused CSV client_token with a changed body is reported, not silently ignored', async () => {
    const api = new FakeScheduling();
    await run(['agent001,Vacation,2027-01-04T09:00:00Z,2027-01-04T17:00:00Z,,hr-1'], deps({ api, ledger: noLedger }));
    const { errors } = await run(['agent001,Vacation,2027-01-05T09:00:00Z,2027-01-05T17:00:00Z,,hr-1'], deps({ api, ledger: noLedger }));
    expect(errors[0]).toMatchObject({ error_code: 'ValidationException', error_reason: 'FIELD_VALIDATION_FAILED fields=ClientToken' });
  });
});

describe('CSV header', () => {
  it('accepts the original spec column names (external_user_key, activity) as aliases', async () => {
    const api = new FakeScheduling();
    const d = deps({ api });
    const csv = 'external_user_key,activity,start,end\nagent001,Vacation,2027-01-04T09:00:00Z,2027-01-04T17:00:00Z\n';
    const summary = await runImport(source(), readRows(Readable.from([csv])), () => buildLookups(new FakeAthena(), INSTANCE_ID), settings(), d);
    expect(summary.counts).toMatchObject({ rows: 1, approved: 1 });
    expect(d.reports.rows('results/')[0]).toMatchObject({ agent_username: 'agent001', timeoff_activity_name: 'Vacation' });
  });
});

describe('data lake resolution', () => {
  it('queries Athena exactly twice per run, never per row', async () => {
    const athena = new FakeAthena();
    await run(validLines(100), deps({ api: new FakeScheduling() }), athena);
    expect(athena.queries).toHaveLength(2);
    expect(new Set(athena.queries).size).toBe(2);
  });

  it('matches usernames and activity names case-insensitively', async () => {
    const api = new FakeScheduling();
    await run(['  AGENT001 ,vacation,2027-01-04T09:00:00Z,2027-01-04T17:00:00Z,,'], deps({ api }));
    expect(api.creates[0]).toMatchObject({ userId: 'user-001' });
  });

  it('fails the run (no rows filed) when the lookups cannot be built', async () => {
    const api = new FakeScheduling();
    const d = deps({ api });
    const summary = await runImport(source(), readRows(csvStream(validLines(3))), async () => {
      throw Object.assign(new Error('Insufficient Lake Formation permission(s)'), { name: 'AthenaQueryError' });
    }, settings(), d);
    expect(summary.outcome).toBe('FAILED');
    expect(summary.fatalError).toContain('Lake Formation');
    expect(api.creates).toHaveLength(0);
  });
});

describe('throttling', () => {
  it('retries honouring RetryAfterSeconds, and the batch still finishes', async () => {
    const api = new FakeScheduling();
    api.createErrors = [
      serviceError('ThrottlingException', { RetryAfterSeconds: 2 }),
      serviceError('ThrottlingException', { RetryAfterSeconds: 3 }),
      serviceError('InternalServerException'),
    ];
    const timing = fakeTiming();
    const { summary } = await run(validLines(20), deps({ api, timing }), new FakeAthena(), { concurrency: 1 });

    expect(summary.counts).toMatchObject({ rows: 20, approved: 20, failed: 0 });
    // Hinted waits are the hint plus jitter (0.5 * 20%); the unhinted one is full jitter (0.5 * 400 ms).
    expect(timing.sleeps.slice(0, 3)).toEqual([2_200, 3_300, 200]);
  });

  it('pauses new rows while any row is throttled', async () => {
    vi.useFakeTimers();
    try {
      const api = new FakeScheduling();
      api.createErrors = [serviceError('ThrottlingException', { RetryAfterSeconds: 10 })];
      const calledAt: number[] = [];
      const create = api.createTimeOff.bind(api);
      api.createTimeOff = async (input) => {
        calledAt.push(Date.now());
        return create(input);
      };
      const timing = { now: () => Date.now(), random: () => 0.5, sleep: (ms: number) => new Promise<void>((r) => setTimeout(r, ms)) };
      const start = Date.now();
      const pending = run(validLines(8), deps({ api, timing }), new FakeAthena(), { concurrency: 3, poll: null });
      await vi.runAllTimersAsync();
      const { summary } = await pending;

      expect(summary.counts).toMatchObject({ rows: 8, submitted: 8, failed: 0 });
      // Rows 1-3 start together; row 1 is throttled (hint capped at maxDelayMs 5 s, +10% jitter). Rows 2-3 were already
      // in flight, but every later create waits for the shared pause instead of piling on.
      const later = calledAt.slice(3).map((t) => t - start);
      expect(later.length).toBeGreaterThan(0);
      expect(Math.min(...later)).toBeGreaterThanOrEqual(5_500);
    } finally {
      vi.useRealTimers();
    }
  });

  it('caps a large RetryAfterSeconds and reports the row once the budget is spent', async () => {
    const api = new FakeScheduling();
    // Exactly one row's worth of attempts (maxAttempts 5): row 1 fails, row 2 goes through.
    api.createErrors = Array.from({ length: 5 }, () => serviceError('ThrottlingException', { RetryAfterSeconds: 600 }));
    const timing = fakeTiming();
    const { errors, summary } = await run(validLines(2), deps({ api, timing }), new FakeAthena(), { concurrency: 1 });

    // Capped at maxDelayMs (5 s) plus at most 20% jitter.
    expect(timing.sleeps.every((ms) => ms <= 6_000)).toBe(true);
    expect(errors).toEqual([expect.objectContaining({ error_code: 'ThrottlingException' })]);
    expect(summary.counts).toMatchObject({ failed: 1, approved: 1 });
  });

  it('does not retry permanent errors', async () => {
    const api = new FakeScheduling();
    api.createErrors = [serviceError('ResourceNotFoundException')];
    const { errors } = await run(validLines(1), deps({ api }));
    expect(api.creates).toHaveLength(1);
    expect(errors[0]).toMatchObject({ error_code: 'ResourceNotFoundException' });
  });
});

describe('decision polling', () => {
  it('a throttled GetTimeOff after a successful create reports SUBMITTED with the id, not FAILED', async () => {
    const api = new FakeScheduling();
    const ledger = new FakeLedger();
    // Enough throttles to use up every retry of the first read (maxAttempts 5).
    api.getErrors = Array.from({ length: 5 }, () => serviceError('ThrottlingException', { RetryAfterSeconds: 1 }));
    const first = await run(validLines(1), deps({ api, ledger }));
    expect(first.errors).toEqual([]);
    expect(first.results[0]).toMatchObject({ status: 'SUBMITTED', time_off_id: expect.stringMatching(/.+/), note: expect.stringContaining('DECISION_NOT_READ: ThrottlingException') });
    expect(first.summary.counts).toMatchObject({ submitted: 1, failed: 0 });
    expect([...ledger.items.values()][0]).toMatchObject({ status: 'SUBMITTED', timeOffId: first.results[0]!.time_off_id });

    // The next run reads the decision by id, without another CreateTimeOff.
    const second = await run(validLines(1), deps({ api, ledger }));
    expect(api.creates).toHaveLength(1);
    expect(second.results[0]).toMatchObject({ status: 'APPROVED', time_off_id: first.results[0]!.time_off_id });
  });

  it('keeps CreateTimeOff and GetTimeOff each under the 2 per second account quota', async () => {
    vi.useFakeTimers();
    try {
      const api = new FakeScheduling();
      api.pendingReads = 0;
      const calls: Record<string, number[]> = { create: [], get: [] };
      const create = api.createTimeOff.bind(api);
      const get = api.getTimeOff.bind(api);
      api.createTimeOff = async (input) => (calls.create!.push(Date.now()), create(input));
      api.getTimeOff = async (ref) => (calls.get!.push(Date.now()), get(ref));
      const timing = { now: () => Date.now(), random: () => 0.5, sleep: (ms: number) => new Promise<void>((r) => setTimeout(r, ms)) };
      const pending = run(validLines(30), deps({ api, timing }), new FakeAthena(), { concurrency: 10, poll: { delaysMs: [2_000, 3_000, 5_000], budgetMs: 15_000 } });
      await vi.runAllTimersAsync();
      const { summary } = await pending;
      expect(summary.counts).toMatchObject({ rows: 30, approved: 30 });

      for (const times of Object.values(calls)) {
        expect(times).toHaveLength(30);
        // Never more than 2 calls in any 1 s window (bucket of 2, refilled at 2/s).
        for (const t of times) expect(times.filter((u) => u >= t && u < t + 1_000).length).toBeLessThanOrEqual(2);
        // And at most 2 per second overall.
        expect((times.length - 2) / ((times.at(-1)! - times[0]!) / 1_000)).toBeLessThanOrEqual(2);
      }
    } finally {
      vi.useRealTimers();
    }
  });

  it('reads each decision 90 s after its create, alongside the creates, without holding a pool slot', async () => {
    vi.useFakeTimers();
    try {
      const api = new FakeScheduling();
      api.pendingReads = 0;
      const createdAt = new Map<string, number>();
      const readAt = new Map<string, number>();
      const create = api.createTimeOff.bind(api);
      const get = api.getTimeOff.bind(api);
      api.createTimeOff = async (input) => {
        const id = await create(input);
        createdAt.set(id, Date.now());
        return id;
      };
      api.getTimeOff = async (ref) => (readAt.set(ref.timeOffId, Date.now()), get(ref));
      const ledger = new FakeLedger();
      const timing = { now: () => Date.now(), random: () => 0.5, sleep: (ms: number) => new Promise<void>((r) => setTimeout(r, ms)) };
      const start = Date.now();
      const pending = run(validLines(100), deps({ api, ledger, timing }), new FakeAthena(), { concurrency: 5, poll: { delaysMs: [90_000], budgetMs: 90_000 } });
      await vi.runAllTimersAsync();
      const { summary } = await pending;

      expect(summary.counts).toMatchObject({ rows: 100, approved: 100, pending: 0 });
      for (const [id, created] of createdAt) expect(readAt.get(id)! - created).toBeGreaterThanOrEqual(90_000);
      // 100 creates at 2/s take about 50 s; waiting reads do not slow them down.
      const creates = [...createdAt.values()];
      expect(Math.max(...creates) - start).toBeLessThan(55_000);
      // The run takes the creates plus one delay, not a delay per row.
      expect(Date.now() - start).toBeLessThan(55_000 + 90_000 + 5_000);
      expect([...ledger.items.values()].every((e) => e.status === 'APPROVED' && e.timeOffId)).toBe(true);
    } finally {
      vi.useRealTimers();
    }
  });

  it('reads rows still PENDING once more after every create, then reports PENDING', async () => {
    const api = new FakeScheduling();
    api.pendingReads = 1; // each time off is PENDING on its first read, decided on the second
    const reads: string[] = [];
    const get = api.getTimeOff.bind(api);
    let lastCreateAt = -1;
    const create = api.createTimeOff.bind(api);
    api.createTimeOff = async (input) => ((lastCreateAt = reads.length), create(input));
    api.getTimeOff = async (ref) => (reads.push(ref.timeOffId), get(ref));
    const { summary } = await run(validLines(4), deps({ api }), new FakeAthena(), { concurrency: 1, poll: { delaysMs: [200], budgetMs: 200 } });
    expect(summary.counts).toMatchObject({ approved: 4, pending: 0 });
    // Two reads per row; the second reads all come after the last create.
    expect(reads).toHaveLength(8);
    expect(reads.length - lastCreateAt).toBeGreaterThanOrEqual(4);

    api.pendingReads = 5; // still deciding after both reads
    const later = await run(validLines(2, 10), deps({ api }), new FakeAthena(), { poll: { delaysMs: [200], budgetMs: 200 } });
    expect(later.summary.counts).toMatchObject({ pending: 2 });
    expect(later.results.every((r) => r.status === 'PENDING' && r.note?.includes('STILL_PENDING'))).toBe(true);
  });

  it('starts no read within 30 s of the Lambda timeout and still writes every row with its id', async () => {
    const api = new FakeScheduling();
    let reads = 0;
    const get = api.getTimeOff.bind(api);
    api.getTimeOff = async (ref) => (reads++, get(ref));
    const ledger = new FakeLedger();
    // 20 s left: the read deadline (30 s before the timeout) has already passed.
    const d = deps({ api, ledger, remainingMs: () => 20_000, safetyMarginMs: 0 });
    const { results, summary } = await run(validLines(3), d, new FakeAthena(), { poll: { delaysMs: [200], budgetMs: 200 } });
    expect(summary.outcome).toBe('COMPLETED');
    expect(reads).toBe(0);
    expect(results).toHaveLength(3);
    expect(results.every((r) => r.status === 'SUBMITTED' && r.time_off_id && r.note?.includes('DECISION_NOT_READ: LambdaTimeBudget'))).toBe(true);
    expect([...ledger.items.values()].every((e) => e.status === 'SUBMITTED' && e.timeOffId)).toBe(true);
  });

  it('finishes within the time budget when a long re-read queue meets the deadline', async () => {
    vi.useFakeTimers();
    try {
      const api = new FakeScheduling();
      api.pendingReads = 10; // Connect is slow: every row is still PENDING at both reads
      const timing = { now: () => Date.now(), random: () => 0.5, sleep: (ms: number) => new Promise<void>((r) => setTimeout(r, ms)) };
      const start = Date.now();
      // 150 s left: reads stop at 120 s. 200 creates take 100 s, so the final pass of 200
      // re-reads (another 100 s at 2/s) cannot finish and must give up at the deadline.
      const d = deps({ api, timing, remainingMs: () => start + 150_000 - Date.now(), safetyMarginMs: 0 });
      const pending = run(validLines(200), d, new FakeAthena(), { concurrency: 5, poll: { delaysMs: [10_000], budgetMs: 10_000 } });
      await vi.runAllTimersAsync();
      const { results, summary } = await pending;

      expect(Date.now() - start).toBeLessThanOrEqual(121_000);
      expect(summary.outcome).toBe('COMPLETED');
      expect(results).toHaveLength(200);
      expect(results.every((r) => r.time_off_id && (r.status === 'PENDING' || r.status === 'SUBMITTED'))).toBe(true);
      expect(results.some((r) => r.note?.includes('DECISION_NOT_READ: LambdaTimeBudget'))).toBe(true);
    } finally {
      vi.useRealTimers();
    }
  });

  it('records the TimeOffId as SUBMITTED before the read, so a run cut short can be resumed by id', async () => {
    const api = new FakeScheduling();
    const ledger = new FakeLedger();
    const statuses: string[] = [];
    const put = ledger.put.bind(ledger);
    ledger.put = async (entry) => (statuses.push(entry.status), put(entry));
    await run(validLines(1), deps({ api, ledger }));
    expect(statuses).toEqual(['SUBMITTED', 'APPROVED']);
  });

  it('reports a still-PENDING row as PENDING (not an error) and a re-run reads the decision', async () => {
    const api = new FakeScheduling();
    api.pendingReads = 50;
    const ledger = new FakeLedger();
    const first = await run(validLines(1), deps({ api, ledger }));
    expect(first.results[0]).toMatchObject({ status: 'PENDING', note: expect.stringContaining('STILL_PENDING') });
    expect(first.summary.outcome).toBe('COMPLETED');

    api.pendingReads = 0;
    const tokenBefore = api.creates[0]!.clientToken;
    // The stored request decides after its remaining reads; allow enough reads (each waits
    // its turn under the 2 per second limit) for the second run to see the decision.
    const second = await run(validLines(1), deps({ api, ledger }), new FakeAthena(), { poll: { delaysMs: Array(60).fill(10), budgetMs: 60_000 } });
    // The second run reads the known time off by id; it does not call CreateTimeOff again.
    expect(api.creates).toHaveLength(1);
    expect(api.creates[0]!.clientToken).toBe(tokenBefore);
    expect(second.results[0]).toMatchObject({ status: 'APPROVED' });
    expect(api.distinctTimeOffs).toBe(1);
  });

  it('with polling off, rows are SUBMITTED and GetTimeOff is never called', async () => {
    const api = new FakeScheduling();
    const { results } = await run(validLines(3), deps({ api }), new FakeAthena(), { poll: null });
    expect(results.map((r) => r.status)).toEqual(['SUBMITTED', 'SUBMITTED', 'SUBMITTED']);
    expect(api.gets).toBe(0);
  });
});

describe('streaming', () => {
  /** Import `total` lines from a lazy source; return how far reading ever got ahead of filing. */
  async function maxReadAhead(total: number) {
    let produced = 0;
    let completed = 0;
    let maxAhead = 0;
    // Each line is generated only when the parser asks for more input.
    async function* lines() {
      yield `${HEADER}\n`;
      for (const line of validLines(total)) {
        produced++;
        maxAhead = Math.max(maxAhead, produced - completed);
        yield `${line}\n`;
      }
    }
    const api = new FakeScheduling();
    const original = api.createTimeOff.bind(api);
    api.createTimeOff = async (input) => {
      const id = await original(input);
      completed++;
      return id;
    };
    const summary = await runImport(source(), readRows(Readable.from(lines())), () => buildLookups(new FakeAthena(), INSTANCE_ID), settings({ poll: null }), deps({ api, ledger: noLedger }));
    expect(summary.counts.rows).toBe(total);
    expect(completed).toBe(total);
    return maxAhead;
  }

  it('processes a large file without reading it ahead into memory', async () => {
    const small = await maxReadAhead(2_000);
    const large = await maxReadAhead(20_000);
    // Read-ahead is bounded by the stream buffers (about 16 KB of input, under 1,000 lines
    // here), and does not grow with the file: ten times the rows, same read-ahead.
    expect(large).toBeLessThan(1_000);
    expect(large).toBeLessThanOrEqual(small * 1.1);
  });
});

describe('run control', () => {
  it('stops starting rows when the Lambda time budget is nearly used, and says where', async () => {
    const api = new FakeScheduling();
    let remaining = 900_000;
    api.createTimeOff = ((original) => async (input) => {
      remaining -= 100_000;
      return original(input);
    })(api.createTimeOff.bind(api));
    const notify = vi.fn(async () => undefined);
    const d = deps({ api, remainingMs: () => remaining, safetyMarginMs: 450_000, notifier: { notify } });
    const { summary } = await run(validLines(10), d, new FakeAthena(), { concurrency: 1 });

    expect(summary.outcome).toBe('STOPPED');
    expect(summary.counts.rows).toBe(5);
    expect(summary.stoppedAtRow).toBe(6);
    expect(summary.stopReason).toContain('time budget');
    expect(notify).toHaveBeenCalledWith(expect.objectContaining({ outcome: 'STOPPED' }));
  });

  it('stops the run on AccessDeniedException, since every row would fail the same way', async () => {
    const api = new FakeScheduling();
    api.createErrors = [serviceError('AccessDeniedException')];
    const { summary } = await run(validLines(10), deps({ api }), new FakeAthena(), { concurrency: 1 });
    expect(summary.outcome).toBe('STOPPED');
    expect(summary.stoppedAtRow).toBe(2);
    expect(summary.fatalError).toContain('AccessDeniedException');
    expect(api.creates).toHaveLength(1);
  });

  it('alerts on errors with counts and keys only, and a failed alert does not fail the run', async () => {
    const notify = vi.fn(async () => {
      throw new Error('SNS down');
    });
    const d = deps({ api: new FakeScheduling(), notifier: { notify } });
    const { summary } = await run(['nobody.here,Vacation,2027-02-01T09:00:00Z,2027-02-01T17:00:00Z,,'], d);
    expect(summary.outcome).toBe('COMPLETED_WITH_ERRORS');
    expect(notify).toHaveBeenCalledOnce();
  });

  it('never logs usernames or descriptions from the CSV', async () => {
    const write = vi.spyOn(process.stdout, 'write').mockImplementation(() => true);
    const api = new FakeScheduling();
    api.createErrors = [serviceError('ThrottlingException')];
    await run(['agent001,Vacation,2027-01-04T09:00:00Z,2027-01-04T17:00:00Z,Knee surgery recovery,', 'nobody.here,Vacation,x,y,,'], deps({ api }));
    const logged = write.mock.calls.map((c) => String(c[0])).join('');
    expect(logged).not.toContain('agent001');
    expect(logged).not.toContain('nobody.here');
    expect(logged).not.toContain('Knee surgery');
  });
});
