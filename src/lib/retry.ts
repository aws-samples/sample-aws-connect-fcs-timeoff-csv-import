/**
 * Bounded retry for the connect-scheduling API (ported from the Absence Line sample and
 * re-sized for a batch job).
 *
 * Only ThrottlingException and InternalServerException are retried: they are the two errors
 * the API marks as transient and the two that carry RetryAfterSeconds. Waits follow the
 * "capped exponential backoff with jitter" pattern:
 *   - no hint: full jitter, a random wait in [0, min(maxDelay, base * 2^(attempt-1))];
 *   - with RetryAfterSeconds: at least the hinted wait (capped, so one large hint cannot stall
 *     the batch), plus up to 20% random jitter. Without that jitter, rows throttled together
 *     with the same hint would all retry at the same instant and be throttled together again.
 * Every other error (validation, not found, access denied, quota) is permanent for that row
 * and is reported, not retried.
 *
 * Unlike the voice path there is no caller on the line and no 8 s Lambda limit, so the budget
 * is larger. It is still capped: a single row must not be able to consume the whole Lambda
 * run, and a row that runs out of budget is reported and picked up by the next re-run.
 */

export interface RetryPolicy {
  maxAttempts: number;
  baseDelayMs: number;
  maxDelayMs: number;
  /** Total time the loop may spend on one call, including waits. */
  budgetMs: number;
}

// 8 attempts, up to 20 s per wait, at most 90 s per call. Sized so a burst of throttling
// across a 5-wide pool drains without failing rows, while one stuck row cannot hold a slot
// for more than a minute and a half.
export const DEFAULT_RETRY: RetryPolicy = { maxAttempts: 8, baseDelayMs: 250, maxDelayMs: 20_000, budgetMs: 90_000 };

const RETRYABLE = new Set(['ThrottlingException', 'InternalServerException']);

export interface RetryDeps {
  sleep: (ms: number) => Promise<void>;
  now: () => number;
  random: () => number;
}

export const realDeps: RetryDeps = {
  sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
  now: () => Date.now(),
  random: Math.random,
};

export function isRetryable(error: unknown): boolean {
  return error instanceof Error && RETRYABLE.has(error.name);
}

/** The service's own hint, in ms, when the error carries one. */
export function retryAfterMs(error: unknown): number | undefined {
  const seconds = (error as { RetryAfterSeconds?: unknown })?.RetryAfterSeconds;
  return typeof seconds === 'number' && Number.isFinite(seconds) && seconds >= 0 ? seconds * 1000 : undefined;
}

/** Extra random wait added on top of a RetryAfterSeconds hint, as a fraction of the hint. */
export const HINT_JITTER = 0.2;

export function delayFor(attempt: number, error: unknown, policy: RetryPolicy, random: () => number): number {
  const hinted = retryAfterMs(error);
  if (hinted !== undefined) {
    const floor = Math.min(hinted, policy.maxDelayMs);
    return floor + Math.floor(random() * floor * HINT_JITTER);
  }
  const ceiling = Math.min(policy.maxDelayMs, policy.baseDelayMs * 2 ** (attempt - 1));
  return Math.floor(random() * ceiling);
}

export async function withRetry<T>(
  operation: () => Promise<T>,
  policy: RetryPolicy = DEFAULT_RETRY,
  deps: RetryDeps = realDeps,
  onRetry?: (attempt: number, delayMs: number, error: unknown) => void,
): Promise<T> {
  const started = deps.now();
  for (let attempt = 1; ; attempt++) {
    try {
      return await operation();
    } catch (error) {
      if (!isRetryable(error) || attempt >= policy.maxAttempts) throw error;
      const delayMs = delayFor(attempt, error, policy, deps.random);
      // Do not start a wait that would overrun the budget; surface the error now instead.
      if (deps.now() - started + delayMs > policy.budgetMs) throw error;
      onRetry?.(attempt, delayMs, error);
      await deps.sleep(delayMs);
    }
  }
}

export function isThrottle(error: unknown): boolean {
  return error instanceof Error && error.name === 'ThrottlingException';
}

/**
 * A shared brake for one import run. Per-row backoff alone is not enough for a batch: while
 * one row waits out a throttle, the pool would keep starting new rows at full rate and add to
 * the overload. When any call is throttled, `hold` records how long it was told to wait; every
 * row about to make a new call first `wait`s until that moment, so the whole run slows down
 * together and resumes when the service said it could take more.
 */
export interface ThrottleGate {
  hold(delayMs: number): void;
  wait(): Promise<void>;
}

export function createThrottleGate(deps: RetryDeps): ThrottleGate {
  let until = 0;
  return {
    hold(delayMs) {
      until = Math.max(until, deps.now() + delayMs);
    },
    async wait() {
      const remaining = until - deps.now();
      if (remaining > 0) await deps.sleep(remaining);
    },
  };
}
