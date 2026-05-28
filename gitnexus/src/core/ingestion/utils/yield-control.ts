/**
 * Yield control to the event loop so that progress callbacks, logs,
 * and signal handlers have a chance to run.
 *
 * Used inside long-running synchronous loops (e.g. scope-resolution
 * reference-site walks) to keep the process responsive and observable.
 * Overhead is typically < 1 ms per yield.
 */
export function yieldControl(): Promise<void> {
  return new Promise((resolve) => setImmediate(resolve));
}

let yieldCounter = 0;

/**
 * Every `n` calls perform an actual `yieldControl()`.
 * Returns the promise on the nth call, `undefined` otherwise so the
 * caller can `await yieldEvery(n)` without branching.
 */
export function yieldEvery(n: number): Promise<void> | undefined {
  yieldCounter++;
  if (yieldCounter % n === 0) {
    return yieldControl();
  }
  return undefined;
}

/** Reset the internal counter (useful when reusing the same module across tests). */
export function resetYieldCounter(): void {
  yieldCounter = 0;
}
