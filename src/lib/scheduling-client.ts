/**
 * The importer's only path to the connect-scheduling Time Off API (ported from the Absence
 * Line sample).
 *
 * It uses the official AWS SDK client, which signs every request with SigV4 using the
 * Lambda execution role and calls the GA REST paths:
 *   POST /scheduling/instances/{InstanceId}/users/{UserId}/timeoffs              (CreateTimeOff)
 *   GET  /scheduling/instances/{InstanceId}/users/{UserId}/timeoffs/{TimeOffId}  (GetTimeOff)
 *
 * ApprovalType is fixed to AUTOMATIC: Connect evaluates balances, allowances and overlaps and
 * decides at once, which is what a migration of already-approved leave needs (AWAIT_APPROVAL
 * would park thousands of rows waiting for a supervisor).
 *
 * RuleFailureAction is REJECT unless the stack was deployed with OVERRIDE deliberately
 * (see infrastructure/timeoff-csv-import.yaml). In the GA contract:
 *   REJECT   (default) a failed balance or allowance rule records an ERROR and the request
 *            ends REJECTED - unless the whole window is in the past, where failed rules are
 *            recorded as WARNING and the request is not rejected, whatever this value says.
 *   OVERRIDE a failed rule is recorded as a WARNING and the request ends APPROVED. It never
 *            waives CONFLICTING_TIME_OFF_REQUEST: overlaps always reject.
 * IAM cannot see this field, so the value comes only from deployment configuration, never
 * from the CSV.
 *
 * The SDK's own retries are switched off (maxAttempts 1) so that `withRetry` is the single
 * retry loop and can honour the API's RetryAfterSeconds hint, which the SDK ignores.
 */
import {
  ConnectSchedulingClient,
  CreateTimeOffCommand,
  GetTimeOffCommand,
  type GetTimeOffResponse,
} from '@aws-sdk/client-connectscheduling';
import { log } from './logger.js';
import { DEFAULT_RETRY, isThrottle, realDeps, withRetry, type RetryDeps, type RetryPolicy, type ThrottleGate } from './retry.js';

export const APPROVAL_TYPE = 'AUTOMATIC' as const;
export const RULE_FAILURE_ACTIONS = ['REJECT', 'OVERRIDE'] as const;
export type RuleFailureAction = (typeof RULE_FAILURE_ACTIONS)[number];

export interface CreateTimeOffInput {
  instanceId: string;
  userId: string;
  shiftActivityId: string;
  /** Epoch milliseconds. The API stores the value as sent, to the millisecond. */
  startAt: number;
  endAt: number;
  clientToken: string;
  /** Omitted from the request when absent; the API rejects an empty string. */
  description?: string;
  ruleFailureAction: RuleFailureAction;
}

export interface TimeOffRef {
  instanceId: string;
  userId: string;
  timeOffId: string;
}

/** The two calls the importer makes. Tests replace this with a fake. */
export interface SchedulingApi {
  createTimeOff(input: CreateTimeOffInput): Promise<string>;
  getTimeOff(ref: TimeOffRef): Promise<GetTimeOffResponse>;
}

export function createSchedulingApi(client = new ConnectSchedulingClient({ maxAttempts: 1 })): SchedulingApi {
  return {
    async createTimeOff(input) {
      const response = await client.send(
        new CreateTimeOffCommand({
          InstanceId: input.instanceId,
          UserId: input.userId,
          ShiftActivityId: input.shiftActivityId,
          StartAt: new Date(input.startAt),
          EndAt: new Date(input.endAt),
          ApprovalType: APPROVAL_TYPE,
          RuleFailureAction: input.ruleFailureAction,
          ClientToken: input.clientToken,
          ...(input.description ? { Description: input.description } : {}),
        }),
      );
      if (!response.TimeOffId) throw new Error('CreateTimeOff returned no TimeOffId.');
      return response.TimeOffId;
    },
    getTimeOff: (ref) =>
      client.send(new GetTimeOffCommand({ InstanceId: ref.instanceId, UserId: ref.userId, TimeOffId: ref.timeOffId })),
  };
}

export interface PollPolicy {
  /** Waits before each GetTimeOff after the first; its length caps the number of polls. */
  delaysMs: number[];
  /** Total time spent polling one row, including waits. */
  budgetMs: number;
}

// Up to 6 reads within 15 s. AUTOMATIC requests normally leave PENDING within a second or
// two; a row still PENDING after that is reported as PENDING and re-checked by the next run.
export const DEFAULT_POLL: PollPolicy = { delaysMs: [500, 1_000, 2_000, 3_000, 4_000], budgetMs: 15_000 };

export interface ValidationResult {
  code: string;
  severity: string;
}

export interface Decision {
  timeOffId: string;
  /** APPROVED | REJECTED | PENDING from GetTimeOff, or SUBMITTED when polling is off. */
  status: string;
  validationResults: ValidationResult[];
}

/**
 * Create the time off, then (optionally) read it back until Connect has decided it.
 *
 * Why poll: CreateTimeOff returns only an id. A rejection - and its ValidationResults code,
 * which is what the errors file must carry - is only visible through GetTimeOff. Polling is
 * bounded in count and wall-clock time; a row that is still PENDING is reported as such.
 */
export async function fileAndAwaitDecision(
  api: SchedulingApi,
  input: CreateTimeOffInput,
  options: { retry?: RetryPolicy; poll?: PollPolicy | null; deps?: RetryDeps; gate?: ThrottleGate } = {},
): Promise<Decision> {
  const retry = options.retry ?? DEFAULT_RETRY;
  const poll = options.poll === undefined ? DEFAULT_POLL : options.poll;
  const deps = options.deps ?? realDeps;
  const onRetry = (operation: string) => (attempt: number, delayMs: number, error: unknown) => {
    // A throttle slows the whole run, not just this row (see ThrottleGate).
    if (isThrottle(error)) options.gate?.hold(delayMs);
    log.warn('Retrying connect-scheduling call', { operation, attempt, delayMs, error: (error as Error).name });
  };

  // Retrying CreateTimeOff is safe because the ClientToken makes it idempotent.
  const timeOffId = await withRetry(() => api.createTimeOff(input), retry, deps, onRetry('CreateTimeOff'));
  if (!poll) return { timeOffId, status: 'SUBMITTED', validationResults: [] };

  const ref = { instanceId: input.instanceId, userId: input.userId, timeOffId };
  const started = deps.now();
  let latest = await withRetry(() => api.getTimeOff(ref), retry, deps, onRetry('GetTimeOff'));
  for (const delayMs of poll.delaysMs) {
    if (latest.Status !== 'PENDING') break;
    if (deps.now() - started + delayMs > poll.budgetMs) break;
    await deps.sleep(delayMs);
    latest = await withRetry(() => api.getTimeOff(ref), retry, deps, onRetry('GetTimeOff'));
  }

  return {
    timeOffId,
    status: latest.Status ?? 'PENDING',
    validationResults: (latest.ValidationResults ?? []).map((r) => ({ code: String(r.Code), severity: String(r.Severity) })),
  };
}

/** A short, stable description of an API error for the errors file: name, Reason, fields. */
export function describeApiError(error: unknown): { code: string; reason: string } {
  const e = error as { name?: string; message?: string; Reason?: string; FieldList?: { Name?: string }[] };
  const name = e?.name ?? 'Error';
  const fields = (e?.FieldList ?? []).map((f) => f.Name).filter(Boolean).join(',');
  const parts = [e?.Reason, fields && `fields=${fields}`].filter(Boolean).join(' ');
  return { code: name, reason: parts || e?.message || name };
}
