/**
 * Bounded concurrency over an async iterable, with backpressure.
 *
 * At most `limit` tasks are in flight, and the next item is pulled from the source only when
 * a slot frees up. Pulling lazily is what keeps the import streaming: the CSV is read about
 * as fast as rows are filed, never ahead into memory. `shouldStop` is checked before each
 * new item, so a time budget or fatal error stops dispatching while in-flight rows finish;
 * the first item that was read but not started is returned so the run can report where it
 * stopped. `task` must not reject; the importer turns every row failure into an outcome.
 */
export async function forEachBounded<T>(
  items: AsyncIterable<T>,
  limit: number,
  task: (item: T) => Promise<void>,
  shouldStop: () => boolean = () => false,
): Promise<{ stoppedAt?: T }> {
  const inFlight = new Set<Promise<void>>();
  let stoppedAt: T | undefined;
  for await (const item of items) {
    if (shouldStop()) {
      stoppedAt = item;
      break;
    }
    const running: Promise<void> = task(item).finally(() => inFlight.delete(running));
    inFlight.add(running);
    if (inFlight.size >= limit) await Promise.race(inFlight);
  }
  await Promise.all(inFlight);
  return stoppedAt === undefined ? {} : { stoppedAt };
}
