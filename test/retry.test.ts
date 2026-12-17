import { describe, expect, it } from 'vitest';
import { DEFAULT_RETRY, createThrottleGate, delayFor, isRetryable, isThrottle, retryAfterMs, withRetry } from '../src/lib/retry.js';
import { fakeTiming, serviceError } from './fakes.js';

const policy = { maxAttempts: 4, baseDelayMs: 100, maxDelayMs: 1_000, budgetMs: 5_000 };

describe('retry', () => {
  it('retries only ThrottlingException and InternalServerException', () => {
    expect(isRetryable(serviceError('ThrottlingException'))).toBe(true);
    expect(isRetryable(serviceError('InternalServerException'))).toBe(true);
    for (const name of ['ValidationException', 'AccessDeniedException', 'ResourceNotFoundException', 'ConflictException', 'ServiceQuotaExceededException']) {
      expect(isRetryable(serviceError(name))).toBe(false);
    }
    expect(isRetryable('not an error')).toBe(false);
  });

  it('honours RetryAfterSeconds, capped at maxDelayMs', () => {
    expect(retryAfterMs(serviceError('ThrottlingException', { RetryAfterSeconds: 0.3 }))).toBe(300);
    expect(retryAfterMs(serviceError('ThrottlingException', { RetryAfterSeconds: -1 }))).toBeUndefined();
    // At least the hint, plus up to 20% jitter (0.5 * 20% here).
    expect(delayFor(1, serviceError('ThrottlingException', { RetryAfterSeconds: 0.3 }), policy, () => 0.5)).toBe(330);
    expect(delayFor(1, serviceError('ThrottlingException', { RetryAfterSeconds: 60 }), policy, () => 0.5)).toBe(1_100);
  });

  it('never waits less than the hint, and spreads rows that got the same hint', () => {
    const error = serviceError('ThrottlingException', { RetryAfterSeconds: 2 });
    expect(delayFor(1, error, policy, () => 0)).toBe(1_000);
    const big = { ...policy, maxDelayMs: 20_000 };
    expect(delayFor(1, error, big, () => 0)).toBe(2_000);
    expect(delayFor(1, error, big, () => 0.999)).toBe(2_399);
  });

  it('shares one throttle pause across a run', async () => {
    const timing = fakeTiming(0);
    const gate = createThrottleGate(timing);
    await gate.wait();
    expect(timing.sleeps).toEqual([]);
    gate.hold(3_000);
    gate.hold(1_000); // a shorter hold never shortens the pause
    await gate.wait();
    expect(timing.sleeps).toEqual([3_000]);
    await gate.wait();
    expect(timing.sleeps).toEqual([3_000]);
    expect(isThrottle(serviceError('ThrottlingException'))).toBe(true);
    expect(isThrottle(serviceError('InternalServerException'))).toBe(false);
  });

  it('backs off exponentially with full jitter when there is no hint', () => {
    const error = serviceError('InternalServerException');
    expect([1, 2, 3, 4, 5].map((a) => delayFor(a, error, policy, () => 0.999))).toEqual([99, 199, 399, 799, 999]);
  });

  it('stops at maxAttempts and rethrows the last error', async () => {
    const timing = fakeTiming(0);
    let calls = 0;
    await expect(withRetry(async () => { calls++; throw serviceError('ThrottlingException'); }, policy, timing)).rejects.toThrow('ThrottlingException');
    expect(calls).toBe(4);
  });

  it('does not start a wait that would overrun the budget', async () => {
    const timing = fakeTiming(0);
    let calls = 0;
    const tight = { ...policy, budgetMs: 1_500 };
    await expect(
      withRetry(async () => { calls++; throw serviceError('ThrottlingException', { RetryAfterSeconds: 1 }); }, tight, timing),
    ).rejects.toThrow();
    expect(timing.sleeps).toEqual([1_100]);
    expect(calls).toBe(2);
  });

  it('never retries a permanent error', async () => {
    let calls = 0;
    await expect(withRetry(async () => { calls++; throw serviceError('ValidationException'); }, policy, fakeTiming())).rejects.toThrow();
    expect(calls).toBe(1);
  });

  it('has a capped default budget sized for a batch', () => {
    expect(DEFAULT_RETRY.budgetMs).toBeLessThanOrEqual(90_000);
    expect(DEFAULT_RETRY.maxDelayMs).toBeLessThanOrEqual(DEFAULT_RETRY.budgetMs);
  });
});
