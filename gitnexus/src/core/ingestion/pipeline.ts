/**
 * Pipeline orchestrator — dependency-ordered ingestion pipeline.
 *
 * The pipeline is composed of named phases with explicit dependencies.
 * Each phase is defined in its own file under `pipeline-phases/`.
 * The runner in `pipeline-phases/runner.ts` executes phases in
 * topological order, passing typed outputs from upstream phases as
 * inputs to downstream phases.
 *
 * To add a new phase:
 * 1. Create a new file in `pipeline-phases/` following the pattern
 * 2. Export it from `pipeline-phases/index.ts`
 * 3. Add it to the `ALL_PHASES` array below
 *
 * See ARCHITECTURE.md for the full phase dependency diagram.
 */

import fs from 'node:fs/promises';
import path from 'node:path';
import { createKnowledgeGraph } from '../graph/graph.js';
import { type PipelineProgress } from 'gitnexus-shared';
import { PipelineResult } from '../../types/pipeline.js';
import {
  runPipeline,
  getPhaseOutputOptional,
  scanPhase,
  structurePhase,
  markdownPhase,
  cobolPhase,
  parsePhase,
  routesPhase,
  toolsPhase,
  ormPhase,
  crossFilePhase,
  scopeResolutionPhase,
  mroPhase,
  communitiesPhase,
  processesPhase,
  type ScopeResolutionOutput,
  type PipelinePhase,
  type CommunitiesOutput,
  type ProcessesOutput,
} from './pipeline-phases/index.js';
import type { ResolutionOutcome } from './scope-resolution/resolution-outcome.js';
import { resolvePipelineConfig } from './pipeline-config.js';
import type { PhaseMetrics } from './observability/phase-metrics.js';
import { PipelineTracer } from './observability/pipeline-trace.js';
import { initSyncLogger, closeSyncLogger, flushSyncLogger } from './utils/sync-logger.js';
import { isDev } from './utils/env.js';
import { logger } from '../../core/logger.js';

export interface PipelineOptions {
  /** Skip MRO, community detection, and process extraction for faster test runs. */
  skipGraphPhases?: boolean;
  /** Skip scope resolution (symbol binding, reference lookup, call-graph edges). */
  skipScopeResolution?: boolean;
  /** Skip MRO phase specifically. */
  skipMro?: boolean;
  /** Force sequential parsing (no worker pool). Useful for testing the sequential path. */
  skipWorkers?: boolean;
  /**
   * @internal Test-only override for worker-pool gating thresholds.
   * When unset, production defaults apply (15 files OR 512 KB total bytes).
   * Setting either field lowers the corresponding threshold so small test
   * fixtures can still exercise the worker-pool path. Do not use from
   * production call sites.
   */
  workerThresholdsForTest?: {
    minFiles?: number;
    minBytes?: number;
  };
  /**
   * @internal Test-only override for the worker script URL the pool
   * spawns. When unset, parse-impl resolves `parse-worker.js` from the
   * adjacent `workers/` directory (or the compiled `dist/` fallback
   * under vitest). Integration tests use this to inject a custom
   * worker script that deterministically triggers worker-pool
   * resilience paths (e.g., crash-on-poison-file) — same precedent as
   * `workerThresholdsForTest`. Do not use from production call sites.
   */
  workerUrlForTest?: URL;
  /**
   * Incremental-indexing parse cache. When provided:
   *   - The parse phase looks up each chunk's content hash in
   *     `parseCache.entries`. On hit, it replays the cached
   *     `ParseWorkerResult[]` instead of dispatching to workers.
   *   - On miss, it runs the workers as today and stores the new
   *     results in `parseCache.entries` keyed by chunk hash.
   * The caller (`run-analyze.ts`) is responsible for loading the cache
   * before the pipeline runs and persisting it after. Cache survives
   * `--force` because keys are content-addressed.
   * See `gitnexus/src/storage/parse-cache.ts`.
   */
  parseCache?: import('../../storage/parse-cache.js').ParseCache;
  /**
   * Worker pool size override, threaded from the CLI `--workers` flag
   * via `AnalyzeOptions`. When set, parse-impl passes this directly to
   * `createWorkerPool` so the pool sizing bypasses the env-var fallback
   * in `resolveAutoPoolSize`. The env-var channel
   * (`GITNEXUS_WORKER_POOL_SIZE`) remains as a back-compat fallback when
   * this field is undefined. Setting `workerPoolSize: 0` disables the
   * pool entirely (sequential fallback) — equivalent to `skipWorkers`
   * but expressed in the same units as `--workers <N>` so long-running
   * hosts (eval-server, MCP daemon) can size per-call without leaking
   * `process.env` state across analyze invocations.
   */
  workerPoolSize?: number;
  /**
   * Number of chunks whose file contents may be read into memory in
   * parallel while the worker pool is busy dispatching the current
   * chunk. Pre-fetching overlaps disk I/O for chunk N+1..N+K with the
   * worker compute on chunk N — modest but real wall-clock win on
   * repos large enough to chunk. Worker dispatch itself remains serial
   * because `WorkerPool.dispatch` is not reentrant (concurrent calls
   * would race on the shared per-slot busy/in-flight state).
   *
   * `1` matches today's pure-serial behavior; `2` is the documented
   * default (`GITNEXUS_PARSE_CHUNK_CONCURRENCY`). Falls back to the
   * env var when undefined; defaults to 2 when neither is set.
   */
  parseChunkConcurrency?: number;
  /**
   * Byte budget per parse chunk (in bytes). When set, parse-impl uses
   * this instead of the `GITNEXUS_CHUNK_BYTE_BUDGET` env var or the
   * built-in 2 MB default. Smaller values produce more chunks (finer
   * cache-hit granularity, more worker dispatches); larger values
   * batch more files per dispatch.
   *
   * Threading the value through options instead of the env var lets
   * tests vary the chunk layout per-call without `vi.resetModules` and
   * lets long-running hosts (eval-server, MCP daemon) size per-call
   * without leaking `process.env` state across invocations.
   */
  chunkByteBudget?: number;
  /**
   * Phase-level checkpoint store. When provided, the runner persists
   * the graph and phase outputs to disk after each phase. On restart,
   * completed phases are restored and skipped.
   */
  checkpointStore?: import('../../storage/checkpoint-store.js').CheckpointStore;
  /**
   * Directory for observability artifacts (sync-phase.log, trace.jsonl,
   * index-report.json). Defaults to `.gitnexus/` under the repo path.
   */
  observabilityDir?: string;
}

// ── Phase registry ─────────────────────────────────────────────────────────

/**
 * All pipeline phases with their dependency relationships.
 *
 * Phase dependency graph:
 *
 *   scan → structure → [markdown, cobol] → parse → [routes, tools, orm]
 *     → crossFile → mro → communities → processes
 *
 * To add a new phase: create a file in pipeline-phases/, export the phase
 * object, and add it to the appropriate position in this array.
 */
function buildPhaseList(options?: PipelineOptions): PipelinePhase[] {
  const config = resolvePipelineConfig(options);
  const phases: PipelinePhase[] = [
    scanPhase,
    structurePhase,
    markdownPhase,
    cobolPhase,
    parsePhase,
    routesPhase,
    toolsPhase,
    ormPhase,
    crossFilePhase,
  ];

  if (!config.skipScopeResolution) {
    phases.push(scopeResolutionPhase);
  }

  if (!config.skipGraphPhases) {
    phases.push(mroPhase, communitiesPhase, processesPhase);
  }

  return phases;
}

// ── Index report generation ────────────────────────────────────────────────

interface IndexReportPhase {
  name: string;
  durationMs: number;
  itemsProcessed?: number;
  itemsPerSecond?: number;
  peakMemoryMB?: number;
  status: 'completed' | 'skipped' | 'failed';
  subPhases?: Array<{ name: string; durationMs: number; itemCount?: number; throughput?: number }>;
  errors?: Array<{ time: number; message: string; recoverable: boolean }>;
}

interface IndexReport {
  repo: string;
  commit?: string;
  startedAt: string;
  completedAt: string;
  totalDurationMs: number;
  phases: IndexReportPhase[];
  traceFile?: string;
  logFile?: string;
  checkpointFile?: string;
}

async function writeIndexReport(
  repoPath: string,
  observabilityDir: string,
  pipelineStart: number,
  results: ReadonlyMap<string, { phaseName: string; output: unknown; durationMs: number }>,
  traceFile?: string,
): Promise<void> {
  const reportPath = path.join(observabilityDir, 'index-report.json');
  const report: IndexReport = {
    repo: repoPath,
    startedAt: new Date(pipelineStart).toISOString(),
    completedAt: new Date().toISOString(),
    totalDurationMs: Date.now() - pipelineStart,
    phases: [],
    traceFile,
    logFile: path.join(observabilityDir, 'sync-phase.log'),
    checkpointFile: path.join(observabilityDir, 'checkpoints', 'manifest.json'),
  };

  for (const [name, result] of results) {
    // Try to extract metrics from phase output if available
    const output = result.output as Record<string, unknown> | undefined;
    const metrics = output?.metrics as PhaseMetrics | undefined;

    report.phases.push({
      name,
      durationMs: result.durationMs,
      itemsProcessed: metrics?.itemsProcessed,
      itemsPerSecond: metrics?.itemsPerSecond,
      peakMemoryMB: metrics?.peakMemoryMB,
      status: 'completed',
      subPhases: metrics?.subPhases?.map((s) => ({
        name: s.name,
        durationMs: s.endTime ? s.endTime - s.startTime : 0,
        itemCount: s.itemCount,
        throughput: s.throughput,
      })),
      errors: metrics?.errors,
    });
  }

  await fs.mkdir(observabilityDir, { recursive: true });
  await fs.writeFile(reportPath, JSON.stringify(report, null, 2), 'utf-8');
}

// ── Pipeline orchestrator ─────────────────────────────────────────────────

export const runPipelineFromRepo = async (
  repoPath: string,
  onProgress: (progress: PipelineProgress) => void,
  options?: PipelineOptions,
): Promise<PipelineResult> => {
  const config = resolvePipelineConfig(options);
  const graph = createKnowledgeGraph();
  const pipelineStart = Date.now();

  // Initialize observability infrastructure
  const observabilityDir = options?.observabilityDir ?? path.join(repoPath, '.gitnexus');
  initSyncLogger(observabilityDir);
  const tracer = new PipelineTracer(`index-${repoPath}`);
  const pipelineSpan = tracer.startSpan('pipeline');

  const phases = buildPhaseList(options);

  const results = await runPipeline(phases, {
    repoPath,
    graph,
    onProgress,
    options,
    pipelineStart,
    checkpointStore: options?.checkpointStore,
  });

  tracer.endSpan(pipelineSpan);

  // Extract final results for the PipelineResult contract
  const parseOutput = getPhaseOutputOptional<{ totalFiles: number; usedWorkerPool: boolean }>(
    results,
    'parse',
  );
  const totalFiles = parseOutput?.totalFiles ?? 0;
  const usedWorkerPool = parseOutput?.usedWorkerPool ?? false;

  let communityResult: CommunitiesOutput['communityResult'] | undefined;
  let processResult: ProcessesOutput['processResult'] | undefined;

  const resolutionOutcomes: readonly ResolutionOutcome[] = config.skipScopeResolution
    ? []
    : (getPhaseOutputOptional<ScopeResolutionOutput>(results, 'scopeResolution')
        ?.resolutionOutcomes ?? []);

  if (!config.skipGraphPhases) {
    communityResult = getPhaseOutputOptional<CommunitiesOutput>(
      results,
      'communities',
    )?.communityResult;
    processResult = getPhaseOutputOptional<ProcessesOutput>(results, 'processes')?.processResult;
  }

  const scopeSkipped = config.skipScopeResolution ? ', scope resolution skipped' : '';
  onProgress({
    phase: 'complete',
    percent: 100,
    message:
      communityResult && processResult
        ? `Graph complete! ${communityResult.stats.totalCommunities} communities, ${processResult.stats.totalProcesses} processes detected.`
        : `Graph complete! (graph phases skipped${scopeSkipped})`,
    stats: {
      filesProcessed: totalFiles,
      totalFiles,
      nodesCreated: graph.nodeCount,
    },
  });

  // Write observability artifacts
  const traceFile = path.join(observabilityDir, 'trace.jsonl');
  try {
    await fs.writeFile(traceFile, tracer.exportJsonl(), 'utf-8');
  } catch (err) {
    if (isDev) {
      logger.warn({ err }, 'Failed to write trace.jsonl');
    }
  }

  try {
    await writeIndexReport(repoPath, observabilityDir, pipelineStart, results, traceFile);
  } catch (err) {
    if (isDev) {
      logger.warn({ err }, 'Failed to write index-report.json');
    }
  }

  flushSyncLogger();
  closeSyncLogger();

  return {
    graph,
    repoPath,
    totalFileCount: totalFiles,
    communityResult,
    processResult,
    resolutionOutcomes,
    usedWorkerPool,
  };
};
