/**
 * Centralized pipeline configuration — single source of truth for phase skips,
 * timeouts, and criticality.
 *
 * Fixes the env-var consistency bug where `buildPhaseList()` and
 * `runPipelineFromRepo()` each parsed environment variables independently,
 * leading to crashes when a phase was skipped during execution but expected
 * during result extraction.
 *
 * Usage:
 *   const config = resolvePipelineConfig(options);
 *   const phases = buildPhaseList(config);          // uses config.skipGraphPhases
 *   // ... run pipeline ...
 *   if (!config.skipGraphPhases) {                 // same object, same value
 *     communityResult = getPhaseOutput(results, 'communities').communityResult;
 *   }
 */

import type { PipelineOptions } from './pipeline.js';

export interface PipelineConfig {
  /** Skip MRO, community detection, and process extraction. */
  skipGraphPhases: boolean;
  /** Skip scope resolution (symbol binding, reference lookup, call-graph edges). */
  skipScopeResolution: boolean;
  /** Skip MRO phase specifically. */
  skipMro: boolean;
}

function isTruthyEnv(value: string | undefined): boolean {
  if (!value) return false;
  const v = value.toLowerCase();
  return v !== '' && v !== '0' && v !== 'false' && v !== 'no' && v !== 'off';
}

/**
 * Resolve the effective pipeline configuration from options + environment variables.
 *
 * Priority: `options.*` > `process.env.GITNEXUS_SKIP_*`
 */
export function resolvePipelineConfig(options?: PipelineOptions): PipelineConfig {
  return {
    skipGraphPhases: Boolean(
      options?.skipGraphPhases ?? isTruthyEnv(process.env.GITNEXUS_SKIP_GRAPH_PHASES),
    ),
    skipScopeResolution: Boolean(
      options?.skipScopeResolution ?? isTruthyEnv(process.env.GITNEXUS_SKIP_SCOPE_RESOLUTION),
    ),
    skipMro: Boolean(options?.skipMro ?? isTruthyEnv(process.env.GITNEXUS_SKIP_MRO_PHASE)),
  };
}

/**
 * Per-phase timeout defaults (milliseconds).
 *
 * These are **soft** timeouts — the runner wraps each phase in a
 * `Promise.race` with the timeout. For synchronous CPU-bound phases
 * the timeout only fires after the event loop regains control; for
 * truly stuck sync loops use `PhaseHealthMonitor` + `worker.terminate()`.
 */
export const PHASE_TIMEOUTS: Readonly<Record<string, number>> = {
  scan: 5 * 60 * 1000, // 5 min
  structure: 5 * 60 * 1000, // 5 min
  markdown: 2 * 60 * 1000, // 2 min
  cobol: 2 * 60 * 1000, // 2 min
  parse: 120 * 60 * 1000, // 120 min
  routes: 5 * 60 * 1000, // 5 min
  tools: 5 * 60 * 1000, // 5 min
  orm: 5 * 60 * 1000, // 5 min
  crossFile: 60 * 60 * 1000, // 1 hr
  scopeResolution: 60 * 60 * 1000, // 1 hr
  mro: 10 * 60 * 1000, // 10 min
  communities: 10 * 60 * 1000, // 10 min
  processes: 10 * 60 * 1000, // 10 min
};

/**
 * Phase criticality map.
 *
 * `true`  = phase failure aborts the entire pipeline.
 * `false` = phase failure is logged, empty output is returned, pipeline continues.
 */
export const PHASE_CRITICALITY: Readonly<Record<string, boolean>> = {
  scan: true,
  structure: true,
  markdown: false,
  cobol: false,
  parse: true,
  routes: false,
  tools: false,
  orm: false,
  crossFile: false,
  scopeResolution: false,
  mro: false,
  communities: false,
  processes: false,
};
