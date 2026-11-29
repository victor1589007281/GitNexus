/**
 * Pipeline Phase Runner
 *
 * Executes pipeline phases in dependency order using Kahn's topological sort.
 * Each phase receives typed outputs from its upstream dependencies.
 *
 * The runner is intentionally simple:
 * - No dynamic phase loading
 * - No plugin system
 * - Static phase graph, compile-time type safety
 * - Sequential execution (parallel support is architecturally possible
 *   but most phases have linear dependencies)
 */

import type { PipelinePhase, PipelineContext, PhaseResult } from './types.js';
import { isDev } from '../utils/env.js';
import { PhaseMetricsCollector } from '../observability/phase-metrics.js';
import { syncLog } from '../utils/sync-logger.js';
import { yieldEvery } from '../utils/yield-control.js';
import { resolvePhaseTimeoutMs, withPhaseTimeout } from '../utils/phase-timeout.js';

import { logger } from '../../logger.js';

function assertUniquePhaseNames(phases: readonly PipelinePhase[]): void {
  const seen = new Set<string>();
  for (const phase of phases) {
    if (seen.has(phase.name)) {
      throw new Error(`Duplicate phase name: '${phase.name}'`);
    }
    seen.add(phase.name);
  }
}

/**
 * Validate that the phases form a valid dependency graph (no cycles, all deps present).
 * Returns phases in topological execution order.
 *
 * `satisfied` names phases whose results are already available (a deferred
 * follow-up run over the same context, #3016). Their edges are dropped rather
 * than validated, because they are resolved by definition.
 */
function topologicalSort(
  phases: readonly PipelinePhase[],
  satisfied: ReadonlySet<string> = new Set(),
): PipelinePhase[] {
  assertUniquePhaseNames(phases);
  const phaseMap = new Map<string, PipelinePhase>(phases.map((p) => [p.name, p]));

  // Validate all deps exist
  for (const phase of phases) {
    for (const dep of phase.deps) {
      if (!phaseMap.has(dep) && !satisfied.has(dep)) {
        throw new Error(`Phase '${phase.name}' depends on '${dep}', which is not registered`);
      }
    }
  }

  // Kahn's algorithm
  const inDegree = new Map<string, number>();
  const reverseDeps = new Map<string, string[]>();

  for (const phase of phases) {
    const pendingDeps = phase.deps.filter((dep) => !satisfied.has(dep));
    inDegree.set(phase.name, pendingDeps.length);
    for (const dep of pendingDeps) {
      let rev = reverseDeps.get(dep);
      if (!rev) {
        rev = [];
        reverseDeps.set(dep, rev);
      }
      rev.push(phase.name);
    }
  }

  const sorted: PipelinePhase[] = [];
  const queue = [...inDegree.entries()].filter(([, d]) => d === 0).map(([name]) => name);

  while (queue.length > 0) {
    const name = queue.shift()!;
    sorted.push(phaseMap.get(name)!);

    for (const dependent of reverseDeps.get(name) ?? []) {
      const newDeg = (inDegree.get(dependent) ?? 1) - 1;
      inDegree.set(dependent, newDeg);
      if (newDeg === 0) queue.push(dependent);
    }
  }

  if (sorted.length !== phases.length) {
    const remaining = new Set(
      [...inDegree.entries()].filter(([, d]) => d > 0).map(([name]) => name),
    );
    const cyclePath = findCyclePath(remaining, phaseMap);
    const dependentsBlocked = remaining.size - new Set(cyclePath).size;
    let message = `Cycle detected in pipeline phases: ${cyclePath.join(' -> ')}`;
    if (dependentsBlocked > 0) {
      message += ` (and ${dependentsBlocked} transitive dependent${dependentsBlocked === 1 ? '' : 's'} blocked)`;
    }
    throw new Error(message);
  }

  return sorted;
}

/**
 * Find a concrete cycle path among the phases that Kahn's algorithm could not drain.
 *
 * Kahn's leftovers include both true cycle members AND phases transitively dependent
 * on them. To produce an actionable error message, we DFS over the leftovers (using
 * each leftover's `deps` as edges) until we hit a back-edge — that closes the cycle.
 * The returned list is the cycle in order with the entry node repeated at the end:
 * `[A, B, C, A]` for `A -> B -> C -> A`.
 *
 * Falls back to the raw remaining set (sorted) if no back-edge is found, which
 * should be unreachable but keeps the error informative.
 */
function findCyclePath(
  remaining: ReadonlySet<string>,
  phaseMap: ReadonlyMap<string, PipelinePhase>,
): string[] {
  for (const start of remaining) {
    const stack: string[] = [];
    const onStack = new Set<string>();
    const visited = new Set<string>();

    const dfs = (name: string): string[] | null => {
      stack.push(name);
      onStack.add(name);
      visited.add(name);

      const phase = phaseMap.get(name);
      if (phase) {
        for (const dep of phase.deps) {
          if (!remaining.has(dep)) continue; // dep already drained — not part of cycle
          if (onStack.has(dep)) {
            // Back-edge — slice from the first occurrence of `dep` and close the loop.
            const cycleStart = stack.indexOf(dep);
            return [...stack.slice(cycleStart), dep];
          }
          if (!visited.has(dep)) {
            const found = dfs(dep);
            if (found) return found;
          }
        }
      }

      stack.pop();
      onStack.delete(name);
      return null;
    };

    const cycle = dfs(start);
    if (cycle) return cycle;
  }
  // Unreachable in practice (Kahn proved a cycle exists), but stay defensive.
  return [...remaining].sort();
}

/**
 * Execute a set of pipeline phases in dependency order.
 *
 * @param phases  All phases to execute (order doesn't matter — sorted internally)
 * @param ctx     Shared pipeline context
 * @param seed    Results of phases that already ran against this same context,
 *                available to `phases` as dependencies (#3016 deferred derived
 *                phases). Included in the returned map.
 * @returns       Map of phase name → PhaseResult (all completed phases)
 */
export async function runPipeline(
  phases: readonly PipelinePhase[],
  ctx: PipelineContext,
  seed?: ReadonlyMap<string, PhaseResult<unknown>>,
): Promise<ReadonlyMap<string, PhaseResult<unknown>>> {
  // A seeded phase has already run against this context; re-running it would
  // apply its graph writes a second time. "Already ran" is the whole meaning of
  // the seed, so honour it here rather than making every caller pre-filter.
  const satisfied = new Set(seed?.keys() ?? []);
  let sorted: PipelinePhase[];
  try {
    // Duplicate names must be rejected on the caller-supplied list *before*
    // seed-filtering. Filtering first would drop a seeded duplicate and let
    // `topologicalSort` see a unique name (#3102).
    assertUniquePhaseNames(phases);
    sorted = topologicalSort(
      phases.filter((p) => !satisfied.has(p.name)),
      satisfied,
    );
  } catch (err) {
    // Emit a terminal 'error' progress event for graph-validation failures
    // (cycle detected, duplicate phase, missing dep) so CLI/MCP consumers see
    // the failure before the rejection propagates. Symmetric with the
    // per-phase error path below. Best-effort: a throwing handler must not
    // mask the underlying validation error.
    const message = err instanceof Error ? err.message : String(err);
    try {
      ctx.onProgress({
        phase: 'error',
        percent: 100,
        message: 'Pipeline graph validation failed',
        detail: message,
      });
    } catch {
      // Swallow handler errors — preserving the original cause is more important.
    }
    throw err;
  }
  const results = new Map<string, PhaseResult<unknown>>(seed);

  for (const phase of sorted) {
    ctx.options?.signal?.throwIfAborted();
    const start = Date.now();
    // Observability is opt-in: no tracer ⇒ no span, no metrics collector,
    // no timers. A traced run pays a 2s memory sample per phase.
    const spanId = ctx.tracer?.startSpan(phase.name);
    const metrics = ctx.tracer ? new PhaseMetricsCollector(phase.name) : undefined;

    if (isDev) {
      logger.info(`▶ Phase: ${phase.name}`);
    }
    syncLog('pipeline', `Phase '${phase.name}' starting`);

    // Only expose declared dependencies — prevents hidden coupling to undeclared phases.
    const declaredDeps = new Map<string, PhaseResult<unknown>>();
    for (const depName of phase.deps) {
      const depResult = results.get(depName);
      if (depResult) declaredDeps.set(depName, depResult);
    }

    let output: unknown;
    try {
      // Opt-in cap (GITNEXUS_PHASE_TIMEOUT_MS / GITNEXUS_PHASE_TIMEOUTS); with
      // nothing configured this is the phase promise itself, no timer.
      output = await withPhaseTimeout(
        phase.execute(ctx, declaredDeps),
        resolvePhaseTimeoutMs(phase.name),
        phase.name,
      );
    } catch (err) {
      const originalMessage = err instanceof Error ? err.message : String(err);
      const wrapped = new Error(`Phase '${phase.name}' failed: ${originalMessage}`, {
        cause: err,
      });

      // Stop the metrics collector's memory sampler on the failure path too —
      // the snapshot is not attached to a result, but the timer must not leak.
      metrics?.recordError(originalMessage, false);
      metrics?.finalize();

      if (spanId) {
        ctx.tracer?.addTag(spanId, 'status', 'error');
        ctx.tracer?.addTag(spanId, 'error', originalMessage);
        ctx.tracer?.addTag(spanId, 'durationMs', Date.now() - start);
        ctx.tracer?.endSpan(spanId);
      }
      syncLog('pipeline', `Phase '${phase.name}' failed: ${originalMessage}`);

      // Emit a terminal 'error' progress event so CLI/MCP consumers see the failure
      // before the rejection propagates. Best-effort: a throwing handler must not
      // mask the underlying phase error.
      try {
        ctx.onProgress({
          phase: 'error',
          percent: 100,
          message: `Phase '${phase.name}' failed`,
          detail: originalMessage,
        });
      } catch {
        // Swallow handler errors — preserving the original cause is more important.
      }

      throw wrapped;
    }
    const durationMs = Date.now() - start;

    results.set(phase.name, {
      phaseName: phase.name,
      output,
      durationMs,
      metrics: metrics?.finalize(),
    });

    if (spanId) {
      ctx.tracer?.addTag(spanId, 'status', 'ok');
      ctx.tracer?.addTag(spanId, 'durationMs', durationMs);
      ctx.tracer?.endSpan(spanId);
    }

    if (isDev) {
      logger.info(`✓ Phase: ${phase.name} (${durationMs}ms)`);
    }
    syncLog('pipeline', `Phase '${phase.name}' completed in ${durationMs}ms`);

    // Traced runs yield between phases so progress callbacks, signal handlers,
    // and log consumers observe each boundary even when the phases themselves
    // are long synchronous loops. Untraced runs keep today's tight scheduling.
    if (spanId) await yieldEvery(1);
  }

  return results;
}
