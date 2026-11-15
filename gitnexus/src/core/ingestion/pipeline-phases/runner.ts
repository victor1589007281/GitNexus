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
import { PHASE_TIMEOUTS, PHASE_CRITICALITY } from '../pipeline-config.js';
import { PhaseHealthMonitor } from '../observability/health-monitor.js';
import { syncLog } from '../utils/sync-logger.js';

import { logger } from '../../logger.js';
/**
 * Validate that the phases form a valid dependency graph (no cycles, all deps present).
 * Returns phases in topological execution order.
 */
function topologicalSort(phases: readonly PipelinePhase[]): PipelinePhase[] {
  const phaseMap = new Map<string, PipelinePhase>();
  for (const phase of phases) {
    if (phaseMap.has(phase.name)) {
      throw new Error(`Duplicate phase name: '${phase.name}'`);
    }
    phaseMap.set(phase.name, phase);
  }

  // Validate all deps exist
  for (const phase of phases) {
    for (const dep of phase.deps) {
      if (!phaseMap.has(dep)) {
        throw new Error(`Phase '${phase.name}' depends on '${dep}', which is not registered`);
      }
    }
  }

  // Kahn's algorithm
  const inDegree = new Map<string, number>();
  const reverseDeps = new Map<string, string[]>();

  for (const phase of phases) {
    inDegree.set(phase.name, phase.deps.length);
    for (const dep of phase.deps) {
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
 * Execute a phase with an optional timeout.
 *
 * For truly CPU-bound synchronous loops the timeout only fires after the event
 * loop regains control; pair with `PhaseHealthMonitor` for hard timeout coverage.
 */
async function runPhaseWithTimeout<T>(
  phase: PipelinePhase<T>,
  ctx: PipelineContext,
  declaredDeps: ReadonlyMap<string, PhaseResult<unknown>>,
): Promise<T> {
  const timeoutMs = PHASE_TIMEOUTS[phase.name];
  if (!timeoutMs || timeoutMs <= 0) {
    return phase.execute(ctx, declaredDeps);
  }

  const timeoutPromise = new Promise<never>((_, reject) => {
    const timer = setTimeout(() => {
      reject(new Error(`Phase '${phase.name}' timed out after ${timeoutMs}ms`));
    }, timeoutMs);
    // Ensure the timer doesn't keep the process alive if the phase completes
    timer.unref?.();
  });

  return Promise.race([phase.execute(ctx, declaredDeps), timeoutPromise]);
}

/**
 * Execute a set of pipeline phases in dependency order.
 *
 * @param phases  All phases to execute (order doesn't matter — sorted internally)
 * @param ctx     Shared pipeline context
 * @returns       Map of phase name → PhaseResult (all completed phases)
 */
export async function runPipeline(
  phases: readonly PipelinePhase[],
  ctx: PipelineContext,
): Promise<ReadonlyMap<string, PhaseResult<unknown>>> {
  let sorted: PipelinePhase[];
  try {
    sorted = topologicalSort(phases);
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
  const results = new Map<string, PhaseResult<unknown>>();

  // ── Checkpoint restore ──────────────────────────────────────────────────
  if (ctx.checkpointStore) {
    const checkpoint = await ctx.checkpointStore.load();
    if (checkpoint) {
      for (const node of checkpoint.nodes) {
        ctx.graph.addNode(node);
      }
      for (const rel of checkpoint.relationships) {
        ctx.graph.addRelationship(rel);
      }
      for (const [phaseName, rawResult] of checkpoint.results) {
        const phaseDef = sorted.find((p) => p.name === phaseName);
        const output =
          phaseDef?.deserializeOutput && rawResult !== undefined
            ? phaseDef.deserializeOutput(rawResult.output)
            : rawResult.output;
        results.set(phaseName, {
          phaseName: rawResult.phaseName,
          output,
          durationMs: rawResult.durationMs,
        });
      }
      if (isDev) {
        logger.info(
          `⏩ Resumed from checkpoint: ${checkpoint.results.size}/${sorted.length} phases already completed`,
        );
      }
    }
  }

  for (const phase of sorted) {
    if (results.has(phase.name)) {
      if (isDev) {
        logger.info(`⏩ Phase: ${phase.name} (restored from checkpoint)`);
      }
      continue;
    }

    const start = Date.now();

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
    let failed = false;
    const isCritical = PHASE_CRITICALITY[phase.name] ?? true;
    const healthTimeoutMs = phase.name === 'parse' ? 300_000 : 120_000;
    const healthMonitor = new PhaseHealthMonitor(phase.name, healthTimeoutMs);

    try {
      output = await runPhaseWithTimeout(phase, ctx, declaredDeps);
      healthMonitor.dispose();
    } catch (err) {
      healthMonitor.dispose();
      failed = true;
      const originalMessage = err instanceof Error ? err.message : String(err);

      if (!isCritical) {
        // Graceful degradation: log the failure and continue with empty output
        logger.warn(`Phase '${phase.name}' failed (non-critical): ${originalMessage}`);
        syncLog('pipeline', `Phase '${phase.name}' failed (non-critical): ${originalMessage}`);
        // Don't emit onProgress here — PipelinePhase type is too narrow for
        // arbitrary phase names.  Sync log is sufficient for observability.
        // Store an undefined result so downstream phases see "missing" rather
        // than throwing.  This matches the shape consumers expect when a phase
        // is skipped.
        results.set(phase.name, {
          phaseName: phase.name,
          output: undefined,
          durationMs: Date.now() - start,
        });
        continue;
      }

      const wrapped = new Error(`Phase '${phase.name}' failed: ${originalMessage}`, {
        cause: err,
      });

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
    });

    if (isDev) {
      logger.info(`✓ Phase: ${phase.name} (${durationMs}ms)`);
    }
    syncLog('pipeline', `Phase '${phase.name}' completed in ${durationMs}ms`);

    if (ctx.checkpointStore) {
      const serialized = phase.serializeOutput ? phase.serializeOutput(output) : output;
      try {
        await ctx.checkpointStore.savePhase(phase.name, serialized, durationMs, ctx.graph);
      } catch (saveErr) {
        const msg = saveErr instanceof Error ? saveErr.message : String(saveErr);
        logger.warn(`Checkpoint save failed for phase '${phase.name}': ${msg}`);
      }
    }
  }

  return results;
}
