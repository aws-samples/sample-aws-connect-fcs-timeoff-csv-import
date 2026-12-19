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
 * decides in the background, usually within seconds. That is what a migration of
 * already-approved leave needs (AWAIT_APPROVAL would park thousands of rows waiting for a
 * supervisor).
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
import type { RateLimiter } from './rate-limiter.js';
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
  /** Wait before each GetTimeOff, including the first; its length caps the number of reads. */
  delaysMs: number[];
  /** Most time one row spends in poll waits. Waiting for a rate-limit turn is not counted. */
  budgetMs: number;
}

// The importer files a row, frees its slot, and reads the decision once, 90 s after the
// create (DecisionReadDelaySeconds). GetTimeOff has its own 2/s quota, so these reads run
// alongside the creates instead of after them. Rows still PENDING are read once more in a
// final pass after every create (see importer.ts); after that they are reported PENDING and
// the next run reads them again by id. Connect decides in the background: at about 0.75
// creates a second most decisions took seconds, at a steady 2 a second they took minutes.
export const readPolicy = (delayMs: number): PollPolicy => ({ delaysMs: [delayMs], budgetMs: delayMs });
export const DEFAULT_POLL: PollPolicy = readPolicy(90_000);

/** Thrown when a read would start after CallOptions.deadline. */
export class ReadDeadlineError extends Error {
  override name = 'LambdaTimeBudget';
}

export interface ValidationResult {
  code: string;
  severity: string;
}

export interface Decision {
  timeOffId: string;
  /**
   * APPROVED | REJECTED | CANCELLED | PENDING from GetTimeOff, or SUBMITTED when the request
   * was created but its decision was not read (polling off, or GetTimeOff failed).
   */
  status: string;
  validationResults: ValidationResult[];
  /** Why the decision was not read, when GetTimeOff failed after a successful create. */
  readError?: string;
}

export interface CallOptions {
  retry?: RetryPolicy;
  poll?: PollPolicy | null;
  deps?: RetryDeps;
  gate?: ThrottleGate;
  /** Per-operation client-side rate limits (see rate-limiter.ts). */
  limits?: { create?: RateLimiter; get?: RateLimiter };
  /** No GetTimeOff starts after this time (deps.now() clock), so the run can still write its files. */
  deadline?: number;
}

function retryLogger(gate: ThrottleGate | undefined, operation: string) {
  return (attempt: number, delayMs: number, error: unknown) => {
    // A throttle slows the whole run, not just this row (see ThrottleGate).
    if (isThrottle(error)) gate?.hold(delayMs);
    log.warn('Retrying connect-scheduling call', { operation, attempt, delayMs, error: (error as Error).name });
  };
}

/**
 * Read a known time off until Connect has decided it, within the poll policy. Errors are not
 * caught here: the caller decides what a failed read means.
 */
export async function awaitDecision(api: SchedulingApi, ref: TimeOffRef, options: CallOptions = {}): Promise<Decision> {
  const retry = options.retry ?? DEFAULT_RETRY;
  const poll = options.poll ?? DEFAULT_POLL;
  const deps = options.deps ?? realDeps;
  const deadline = options.deadline ?? Number.POSITIVE_INFINITY;
  const read = () =>
    withRetry(
      async () => {
        // A read whose rate-limit turn would come after the deadline gives up at once.
        const allowed = deps.now() <= deadline && (await (options.limits?.get?.acquire(deadline) ?? true));
        if (!allowed) throw new ReadDeadlineError('No time left to read the decision.');
        return api.getTimeOff(ref);
      },
      retry,
      deps,
      retryLogger(options.gate, 'GetTimeOff'),
    );

  let waited = 0;
  let latest: GetTimeOffResponse | undefined;
  for (const delayMs of poll.delaysMs) {
    if (latest && latest.Status !== 'PENDING') break;
    if (waited + delayMs > poll.budgetMs) break;
    if (deps.now() + delayMs > deadline) break;
    await deps.sleep(delayMs);
    waited += delayMs;
    try {
      latest = await read();
    } catch (error) {
      // Out of time after an earlier read: report what that read said.
      if (error instanceof ReadDeadlineError && latest) break;
      throw error;
    }
  }
  latest ??= await read();
  return {
    timeOffId: ref.timeOffId,
    status: latest.Status ?? 'PENDING',
    validationResults: (latest.ValidationResults ?? []).map((r) => ({ code: String(r.Code), severity: String(r.Severity) })),
  };
}

/** CreateTimeOff with retries and the create rate limit. Returns the TimeOffId or throws. */
export function fileTimeOff(api: SchedulingApi, input: CreateTimeOffInput, options: CallOptions = {}): Promise<string> {
  // Retrying CreateTimeOff is safe because the ClientToken makes it idempotent.
  return withRetry(
    async () => {
      await options.limits?.create?.acquire();
      return api.createTimeOff(input);
    },
    options.retry ?? DEFAULT_RETRY,
    options.deps ?? realDeps,
    retryLogger(options.gate, 'CreateTimeOff'),
  );
}

/**
 * Read a decision without throwing. The time off exists, so a failed GetTimeOff leaves the row
 * SUBMITTED with its id (and the next run reads the decision by id) instead of FAILED without one.
 */
export async function readDecision(api: SchedulingApi, ref: TimeOffRef, options: CallOptions = {}): Promise<Decision> {
  try {
    return await awaitDecision(api, ref, options);
  } catch (error) {
    const readError = describeApiError(error).code;
    log.warn('Time off created but its decision could not be read', { error: readError });
    return { timeOffId: ref.timeOffId, status: 'SUBMITTED', validationResults: [], readError };
  }
}

/**
 * Create the time off, then (optionally) read it back until Connect has decided it.
 *
 * Why read at all: CreateTimeOff returns only an id. A rejection - and its ValidationResults
 * code, which is what the errors file must carry - is only visible through GetTimeOff.
 * A failed CreateTimeOff throws; a failed GetTimeOff does not (see readDecision).
 */
export async function fileAndAwaitDecision(api: SchedulingApi, input: CreateTimeOffInput, options: CallOptions = {}): Promise<Decision> {
  const poll = options.poll === undefined ? DEFAULT_POLL : options.poll;
  const timeOffId = await fileTimeOff(api, input, options);
  if (!poll) return { timeOffId, status: 'SUBMITTED', validationResults: [] };
  return readDecision(api, { instanceId: input.instanceId, userId: input.userId, timeOffId }, { ...options, poll });
}

/** A short, stable description of an API error for the errors file: name, Reason, fields. */
export function describeApiError(error: unknown): { code: string; reason: string } {
  const e = error as { name?: string; message?: string; Reason?: string; FieldList?: { Name?: string }[] };
  const name = e?.name ?? 'Error';
  const fields = (e?.FieldList ?? []).map((f) => f.Name).filter(Boolean).join(',');
  const parts = [e?.Reason, fields && `fields=${fields}`].filter(Boolean).join(' ');
  return { code: name, reason: parts || e?.message || name };
}
