/**
 * Zero-dependency lifecycle event bus between lbug-adapter (owner of the core
 * `Database` handle) and pool-adapter (which can cache external `Database`
 * handles injected by tests via `initLbugWithDb`).
 *
 * Kept as a leaf module so neither side mocks the other's module surface.
 */
type CoreDbClosedListener = (db: unknown) => void;

const listeners = new Set<CoreDbClosedListener>();

export const onCoreDbClosed = (listener: CoreDbClosedListener): (() => void) => {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
};

export const notifyCoreDbClosed = (db: unknown): void => {
  for (const listener of [...listeners]) {
    try {
      listener(db);
    } catch {
      /* listener errors must never break close */
    }
  }
};
