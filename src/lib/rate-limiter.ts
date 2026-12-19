/**
 * Client-side rate limit for the connect-scheduling calls.
 *
 * CreateTimeOff and GetTimeOff each have an account-level quota of 2 requests per second
 * (Service Quotas L-B0631CF6 and L-D18C6598, not adjustable). Retry with backoff only reacts
 * after the service has started throttling. A token bucket per operation keeps a run under
 * the quota from the start, however many rows are in flight.
 *
 * Callers are served in order: each acquire() waits for the one before it, then for a token.
 * A caller with a deadline gives up its place without waiting once the deadline cannot be
 * met, so a long queue empties at once instead of at the rate.
 */
import type { RetryDeps } from './retry.js';

export interface RateLimiter {
  /**
   * Resolves true when the caller may send one request, or false (without using a token)
   * when that turn would come after `deadline` (a deps.now() time).
   */
  acquire(deadline?: number): Promise<boolean>;
}

export const unlimited: RateLimiter = { acquire: async () => true };

export function createRateLimiter(ratePerSecond: number, burst: number, deps: Pick<RetryDeps, 'now' | 'sleep'>): RateLimiter {
  if (!(ratePerSecond > 0) || !(burst >= 1)) throw new RangeError('ratePerSecond must be > 0 and burst >= 1.');
  let tokens = burst;
  let last = deps.now();
  let queue: Promise<void> = Promise.resolve();

  const refill = () => {
    const now = deps.now();
    tokens = Math.min(burst, tokens + ((now - last) * ratePerSecond) / 1000);
    last = now;
  };

  return {
    acquire(deadline = Number.POSITIVE_INFINITY) {
      const turn = queue.then(async () => {
        refill();
        const waitMs = tokens < 1 ? Math.ceil(((1 - tokens) * 1000) / ratePerSecond) : 0;
        if (deps.now() + waitMs > deadline) return false;
        if (waitMs > 0) {
          await deps.sleep(waitMs);
          refill();
        }
        tokens -= 1;
        return true;
      });
      queue = turn.then(() => undefined, () => undefined);
      return turn;
    },
  };
}
