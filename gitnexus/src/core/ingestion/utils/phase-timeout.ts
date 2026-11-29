/**
 * Opt-in wall-clock cap for individual pipeline phases.
 *
 * The phase runner has no timeout of its own: a phase that never settles hangs
 * `analyze` forever, with the only evidence being a progress line that stopped
 * moving. The surrounding machinery bounds *parts* of a run (the C++ capture
 * budget, per-file parse budgets, worker-pool tasks), but a phase-level stall —
 * a native call that never returns, a promise whose worker died — has nothing
 * above it to notice.
 *
 * This is opt-in because a wall-clock cap is a policy, not a truth: a
 * legitimately enormous repository can spend hours in `parse` and be perfectly
 * healthy. It is deliberately NOT a criticality system — an expired phase
 * fails the run through the runner's normal error path, so a stalled run still
 * reports one actionable failure instead of publishing a partial graph.
 *
 * Configuration (both read per phase, so they can be tuned without a code
 * change):
 *
 *   GITNEXUS_PHASE_TIMEOUT_MS=1800000        # default cap for every phase
 *   GITNEXUS_PHASE_TIMEOUTS=parse:600000,scope-resolution:1200000
 *                                            # per-phase overrides (ms)
 *
 * A phase with no cap configured runs exactly as before — no timer, no race.
 */

/** Env var: default per-phase cap, in milliseconds. */
export const PHASE_TIMEOUT_ENV = 'GITNEXUS_PHASE_TIMEOUT_MS';
/** Env var: comma-separated `<phase>:<ms>` overrides. */
export const PHASE_TIMEOUTS_ENV = 'GITNEXUS_PHASE_TIMEOUTS';

export class PhaseTimeoutError extends Error {
  constructor(
    readonly phaseName: string,
    readonly timeoutMs: number,
  ) {
    super(
      `Phase '${phaseName}' exceeded its ${timeoutMs}ms wall-clock cap ` +
        `(${PHASE_TIMEOUT_ENV} / ${PHASE_TIMEOUTS_ENV}). Raise or unset the cap, ` +
        'or investigate the phase for a stalled native call.',
    );
    this.name = 'PhaseTimeoutError';
  }
}

const parseMs = (raw: string | undefined): number | undefined => {
  if (raw === undefined) return undefined;
  const trimmed = raw.trim();
  if (trimmed.length === 0) return undefined;
  const value = Number(trimmed);
  // `<= 0` disables the cap for that phase, mirroring the index lock's
  // "unbounded" convention.
  return Number.isFinite(value) && value > 0 ? Math.floor(value) : undefined;
};

/**
 * Per-phase overrides from {@link PHASE_TIMEOUTS_ENV}; malformed entries are
 * skipped. A `<= 0` value is kept (not dropped) so it can mean "uncapped" for
 * that phase rather than silently falling back to the global default.
 */
const parseOverrides = (raw: string | undefined): Map<string, number> => {
  const out = new Map<string, number>();
  if (raw === undefined) return out;
  for (const entry of raw.split(',')) {
    const sep = entry.lastIndexOf(':');
    if (sep <= 0) continue;
    const name = entry.slice(0, sep).trim();
    const value = Number(entry.slice(sep + 1).trim());
    if (name.length > 0 && Number.isFinite(value)) out.set(name, Math.floor(value));
  }
  return out;
};

/**
 * The cap for `phaseName`, or `undefined` when uncapped. An explicit per-phase
 * entry always wins over the global default; a per-phase `0` removes the cap.
 */
export function resolvePhaseTimeoutMs(
  phaseName: string,
  env: NodeJS.ProcessEnv = process.env,
): number | undefined {
  const overrides = parseOverrides(env[PHASE_TIMEOUTS_ENV]);
  if (overrides.has(phaseName)) {
    const value = overrides.get(phaseName)!;
    return value > 0 ? value : undefined;
  }
  return parseMs(env[PHASE_TIMEOUT_ENV]);
}

/**
 * Await `work`, rejecting with {@link PhaseTimeoutError} once `timeoutMs`
 * elapses. `timeoutMs === undefined` returns `work` untouched (no timer).
 *
 * The abandoned promise keeps running: JavaScript cannot cancel it, and the
 * runner's error path exits the analyze immediately afterwards. Its eventual
 * rejection is swallowed here so a stalled phase cannot also take the process
 * down with an unhandled rejection.
 */
export function withPhaseTimeout<T>(
  work: Promise<T>,
  timeoutMs: number | undefined,
  phaseName: string,
): Promise<T> {
  if (timeoutMs === undefined) return work;

  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new PhaseTimeoutError(phaseName, timeoutMs)), timeoutMs);
    // Do not hold the event loop open just for the cap.
    timer.unref?.();
  });

  return Promise.race([work, timeout]).finally(() => {
    if (timer !== undefined) clearTimeout(timer);
    // Late rejection of the losing branch must not surface as unhandled.
    work.catch(() => {});
  });
}
