import { describe, expect, it } from 'vitest';
import { createRateLimiter } from '../src/lib/rate-limiter.js';
import { fakeTiming } from './fakes.js';

describe('rate limiter', () => {
  it('lets a burst through, then spaces calls at the rate', async () => {
    const timing = fakeTiming(0);
    const limiter = createRateLimiter(2, 2, timing);
    const at: number[] = [];
    for (let i = 0; i < 6; i++) {
      await limiter.acquire();
      at.push(timing.now());
    }
    expect(at).toEqual([0, 0, 500, 1_000, 1_500, 2_000]);
  });

  it('serves concurrent callers in order without exceeding the rate', async () => {
    const timing = fakeTiming(0);
    const limiter = createRateLimiter(2, 1, timing);
    const at: number[] = [];
    await Promise.all(Array.from({ length: 4 }, () => limiter.acquire().then(() => at.push(timing.now()))));
    expect(at).toEqual([0, 500, 1_000, 1_500]);
  });

  it('refills while idle, up to the burst size', async () => {
    const timing = fakeTiming(0);
    const limiter = createRateLimiter(2, 2, timing);
    await limiter.acquire();
    await limiter.acquire();
    await timing.sleep(10_000);
    const before = timing.sleeps.length;
    await limiter.acquire();
    await limiter.acquire();
    expect(timing.sleeps.length).toBe(before);
    await limiter.acquire();
    expect(timing.sleeps.at(-1)).toBe(500);
  });

  it('gives up queued turns that would come after the deadline, without waiting', async () => {
    const timing = fakeTiming(0);
    const limiter = createRateLimiter(2, 1, timing);
    // 500 callers at 2/s would need about 250 s; only the turns before 1 s are granted.
    const granted = await Promise.all(Array.from({ length: 500 }, () => limiter.acquire(1_000)));
    expect(granted.filter(Boolean)).toHaveLength(3); // at 0, 500 and 1,000 ms
    expect(timing.now()).toBe(1_000);
    // Turns given up use no token: the next caller without a deadline goes at the rate.
    expect(await limiter.acquire()).toBe(true);
    expect(timing.now()).toBe(1_500);
  });

  it('rejects a nonsensical configuration', () => {
    expect(() => createRateLimiter(0, 1, fakeTiming())).toThrow(RangeError);
    expect(() => createRateLimiter(1, 0, fakeTiming())).toThrow(RangeError);
  });
});
