/**
 * Cross-file binding propagation — extracted from pipeline.ts.
 *
 * Seeds downstream files with resolved type bindings from upstream exports.
 * Files are processed in topological import order so upstream bindings
 * are available when downstream files are re-resolved.
 *
 * @module
 */

import {
  processCalls,
  buildImportedReturnTypes,
  buildImportedRawReturnTypes,
  type ExportedTypeMap,
} from '../call-processor.js';
import type { createResolutionContext } from '../model/resolution-context.js';
import { createASTCache } from '../ast-cache.js';
import {
  type PipelineProgress,
  getLanguageFromFilename,
  type SupportedLanguages,
} from 'gitnexus-shared';
import { readFileContents } from '../filesystem-walker.js';
import { isLanguageAvailable } from '../../tree-sitter/parser-loader.js';
import { isRegistryPrimary } from '../registry-primary-flag.js';
import { topologicalLevelSort } from '../utils/graph-sort.js';
import type { KnowledgeGraph } from '../../graph/types.js';
import { isDev } from '../utils/env.js';
import type Parser from 'tree-sitter';

import { logger } from '../../logger.js';
import { yieldControl } from '../utils/yield-control.js';
import { syncLog } from '../utils/sync-logger.js';
import fs from 'node:fs/promises';
import path from 'node:path';
import { CompactEdgeGraphProxy } from '../graph/compact-edge-graph-proxy.js';
import { FileEdgeSink } from '../graph/file-edge-sink.js';
import { CrossFileCheckpointManager } from '../checkpoint/cross-file-checkpoint.js';

/** Max AST trees to keep in LRU cache for cross-file binding propagation. */
const AST_CACHE_CAP = 50;

/** Minimum percentage of files that must benefit from cross-file seeding. */
const CROSS_FILE_SKIP_THRESHOLD = 0.03;
/** Hard cap on files re-processed during cross-file propagation. */
const MAX_CROSS_FILE_REPROCESS = 2000;

/**
 * Cross-file binding propagation.
 * Returns the number of files re-processed.
 */
export async function runCrossFileBindingPropagation(
  graph: KnowledgeGraph,
  ctx: ReturnType<typeof createResolutionContext>,
  parseExportedTypeMap: ReadonlyMap<string, ReadonlyMap<string, string>>,
  allPathSet: ReadonlySet<string>,
  totalFiles: number,
  repoPath: string,
  pipelineStart: number,
  onProgress: (progress: PipelineProgress) => void,
): Promise<number> {
  if (parseExportedTypeMap.size === 0 || ctx.namedImportMap.size === 0) return 0;

  // Build a local mutable working copy. Per-file re-resolution below mutates
  // this map (each `processCalls` writes that file's exports back into it so
  // later iterations in the same level/loop can resolve transitive bindings).
  // Owning a local copy here keeps `ParseOutput.exportedTypeMap` truly
  // read-only at the phase boundary — no cast, no shared-mutable handoff.
  const exportedTypeMap: ExportedTypeMap = new Map();
  for (const [fp, exports] of parseExportedTypeMap) {
    exportedTypeMap.set(fp, new Map(exports));
  }

  // Buffer cross-file edges in compact form to avoid millions of transient
  // JS-object relationships.  Read operations still hit the real graph so
  // processCalls can query nodes added by earlier pipeline phases.
  const proxy = new CompactEdgeGraphProxy(graph);

  const { levels, cycleCount } = topologicalLevelSort(ctx.importMap);

  if (isDev && cycleCount > 0) {
    logger.info(`🔄 ${cycleCount} files in import cycles (processed last in undefined order)`);
  }

  let filesWithGaps = 0;
  const gapThreshold = Math.max(1, Math.ceil(totalFiles * CROSS_FILE_SKIP_THRESHOLD));
  outer: for (const level of levels) {
    for (const filePath of level) {
      const imports = ctx.namedImportMap.get(filePath);
      if (!imports) continue;
      for (const [, binding] of imports) {
        const upstream = exportedTypeMap.get(binding.sourcePath);
        if (upstream?.has(binding.exportedName)) {
          filesWithGaps++;
          break;
        }
        const def = ctx.model.symbols.lookupExactFull(binding.sourcePath, binding.exportedName);
        if (def?.returnType) {
          filesWithGaps++;
          break;
        }
      }
      if (filesWithGaps >= gapThreshold) break outer;
    }
  }

  const gapRatio = totalFiles > 0 ? filesWithGaps / totalFiles : 0;
  if (gapRatio < CROSS_FILE_SKIP_THRESHOLD && filesWithGaps < gapThreshold) {
    if (isDev) {
      logger.info(
        `⏭️ Cross-file re-resolution skipped (${filesWithGaps}/${totalFiles} files, ${(gapRatio * 100).toFixed(1)}% < ${CROSS_FILE_SKIP_THRESHOLD * 100}% threshold)`,
      );
    }
    return 0;
  }

  // ── Fine-grained level-level checkpoint ─────────────────────────────────
  const checkpointDir = path.join(repoPath, '.gitnexus', 'checkpoints');
  const cpManager = new CrossFileCheckpointManager(checkpointDir);
  let completedLevelIdx = -1;

  const levelCheckpoint = await cpManager.loadLevelCheckpoint();
  if (levelCheckpoint) {
    completedLevelIdx = levelCheckpoint.completedLevelIdx;
    // Restore exportedTypeMap from checkpoint so downstream levels see
    // the accumulated bindings from already-completed levels.
    exportedTypeMap.clear();
    for (const [fp, exports] of levelCheckpoint.exportedTypeMap) {
      exportedTypeMap.set(fp, new Map(exports));
    }
    if (isDev) {
      logger.info(
        `⏩ crossFile level-level checkpoint: resuming after level ${completedLevelIdx}, ${exportedTypeMap.size} files in restored type map`,
      );
    }
    syncLog('crossFile', `Resumed from level-level checkpoint after level ${completedLevelIdx}`);
  }

  // Intentionally reports `phase: 'parsing'` rather than a separate
  // 'crossFile' phase: cross-file re-resolution is logically a continuation of
  // the parsing/resolution work and is bucketed under "parsing" in any
  // telemetry that groups events by phase name. Kept consistent with the
  // upstream `parse` phase's progress events so the UI shows one continuous
  // progress segment instead of a phase flicker. If a future change splits
  // this out into its own phase, also rename `parse-impl.ts` per-chunk
  // progress events accordingly.
  onProgress({
    phase: 'parsing',
    percent: 82,
    message: `Cross-file type propagation (${filesWithGaps}+ files)...`,
    stats: { filesProcessed: totalFiles, totalFiles, nodesCreated: graph.nodeCount },
  });
  syncLog(
    'crossFile',
    `Starting cross-file binding propagation: ${filesWithGaps}+ candidate files, ${levels.length} topological levels`,
  );

  // Spill compact edge batches to disk so memory peak depends on batch size
  // rather than total edge count.  Batches are replayed to the real graph
  // after all levels finish.  Created lazily so tests that never produce
  // edges don't need a writable repo path.  On resume, recover the existing
  // sink so already-completed levels' edges are preserved.
  let sink: FileEdgeSink | undefined;
  if (levelCheckpoint?.edgeSinkPath) {
    try {
      sink = cpManager.recoverEdgeSink(levelCheckpoint.edgeSinkPath);
    } catch {
      // Recovery failed — start a fresh sink.
    }
  }
  const getSink = async (): Promise<FileEdgeSink> => {
    if (sink) return sink;
    const tmpDir = path.join(repoPath, '.gitnexus', 'tmp');
    await fs.mkdir(tmpDir, { recursive: true });
    sink = new FileEdgeSink(tmpDir);
    return sink;
  };

  let crossFileResolved = 0;
  const crossFileStart = Date.now();
  const astCache = createASTCache(AST_CACHE_CAP);
  // Compiled query objects keyed by language name. Shared across all processCalls
  // invocations in this phase so the same tree-sitter query string is only
  // compiled once per language instead of once per file (O(1) vs O(N)).
  const compiledQueryCache = new Map<SupportedLanguages, Parser.Query>();

  // Snapshot total topological candidates for progress math.  We walk the
  // levels once more here (fast — no I/O) so we can report meaningful
  // percentages rather than a frozen display.
  let totalCandidates = 0;
  for (const level of levels) {
    for (const filePath of level) {
      if (totalCandidates >= MAX_CROSS_FILE_REPROCESS) break;
      const imports = ctx.namedImportMap.get(filePath);
      if (!imports) continue;
      if (!allPathSet.has(filePath)) continue;
      const lang = getLanguageFromFilename(filePath);
      if (!lang || !isLanguageAvailable(lang)) continue;
      // Registry-primary languages have their call resolution handled by the
      // scope-resolution pipeline — processCalls skips them immediately. Skip
      // here too so we avoid the I/O cost (readFileContents) and map-building
      // overhead for files that would be no-ops anyway.
      if (isRegistryPrimary(lang)) continue;
      totalCandidates++;
    }
    if (totalCandidates >= MAX_CROSS_FILE_REPROCESS) break;
  }
  const cappedTotal = Math.min(totalCandidates, MAX_CROSS_FILE_REPROCESS);

  /** Emit a progress event every PROGRESS_INTERVAL files so the UI stays alive. */
  const PROGRESS_INTERVAL = 25;

  for (let levelIdx = 0; levelIdx < levels.length; levelIdx++) {
    const level = levels[levelIdx]!;

    // Skip levels already completed according to the checkpoint.
    if (levelIdx <= completedLevelIdx) continue;
    const levelCandidates: {
      filePath: string;
      seeded: Map<string, string>;
      importedReturns: ReadonlyMap<string, string>;
      importedRawReturns: ReadonlyMap<string, string>;
    }[] = [];
    for (const filePath of level) {
      if (crossFileResolved + levelCandidates.length >= MAX_CROSS_FILE_REPROCESS) break;
      const imports = ctx.namedImportMap.get(filePath);
      if (!imports) continue;

      const seeded = new Map<string, string>();
      for (const [localName, binding] of imports) {
        const upstream = exportedTypeMap.get(binding.sourcePath);
        if (upstream) {
          const type = upstream.get(binding.exportedName);
          if (type) seeded.set(localName, type);
        }
      }

      const importedReturns = buildImportedReturnTypes(
        filePath,
        ctx.namedImportMap,
        ctx.model.symbols,
      );
      const importedRawReturns = buildImportedRawReturnTypes(
        filePath,
        ctx.namedImportMap,
        ctx.model.symbols,
      );
      if (seeded.size === 0 && importedReturns.size === 0) continue;
      if (!allPathSet.has(filePath)) continue;

      const lang = getLanguageFromFilename(filePath);
      if (!lang || !isLanguageAvailable(lang)) continue;
      // Registry-primary languages have their call resolution handled by the
      // scope-resolution pipeline — processCalls skips them immediately. Skip
      // here to avoid readFileContents I/O and map-building for no-op files.
      if (isRegistryPrimary(lang)) continue;

      levelCandidates.push({ filePath, seeded, importedReturns, importedRawReturns });
    }

    if (levelCandidates.length === 0) continue;

    const levelPaths = levelCandidates.map((c) => c.filePath);
    const contentMap = await readFileContents(repoPath, levelPaths);

    for (const { filePath, seeded, importedReturns, importedRawReturns } of levelCandidates) {
      const content = contentMap.get(filePath);
      if (!content) continue;

      const reFile = [{ path: filePath, content }];
      const bindings = new Map<string, ReadonlyMap<string, string>>();
      if (seeded.size > 0) bindings.set(filePath, seeded);

      const importedReturnTypesMap = new Map<string, ReadonlyMap<string, string>>();
      if (importedReturns.size > 0) {
        importedReturnTypesMap.set(filePath, importedReturns);
      }

      const importedRawReturnTypesMap = new Map<string, ReadonlyMap<string, string>>();
      if (importedRawReturns.size > 0) {
        importedRawReturnTypesMap.set(filePath, importedRawReturns);
      }

      await processCalls(
        proxy,
        reFile,
        astCache,
        ctx,
        undefined,
        exportedTypeMap,
        bindings.size > 0 ? bindings : undefined,
        importedReturnTypesMap.size > 0 ? importedReturnTypesMap : undefined,
        importedRawReturnTypesMap.size > 0 ? importedRawReturnTypesMap : undefined,
        undefined,
        undefined,
        compiledQueryCache,
      );
      crossFileResolved++;

      // Emit progress every PROGRESS_INTERVAL files so the UI shows real
      // movement instead of a frozen display (cross-file can take minutes
      // on large repos with many cross-file imports).
      if (crossFileResolved % PROGRESS_INTERVAL === 0 || crossFileResolved === cappedTotal) {
        const pct = cappedTotal > 0 ? Math.round((crossFileResolved / cappedTotal) * 8) : 0;
        onProgress({
          phase: 'parsing',
          percent: 82 + pct,
          message: `Cross-file type propagation (${crossFileResolved}/${cappedTotal} files)...`,
          stats: { filesProcessed: crossFileResolved, totalFiles, nodesCreated: graph.nodeCount },
        });
        // Yield to event loop so progress callbacks and health-monitor
        // heartbeats can fire during long cross-file runs.
        await yieldControl();
      }
    }

    if (crossFileResolved >= MAX_CROSS_FILE_REPROCESS) {
      if (isDev)
        logger.info(`⚠️ Cross-file re-resolution capped at ${MAX_CROSS_FILE_REPROCESS} files`);
      break;
    }

    // Save level-level checkpoint after this level completes.
    try {
      await cpManager.saveLevelCheckpoint(levelIdx, exportedTypeMap, sink?.sinkPath);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      logger.warn(`crossFile checkpoint save failed: ${msg}`);
    }

    // Spill compact edges accumulated during this level to disk.
    const batchData = proxy.takeStore();
    if (batchData.store.edgeCount > 0) {
      await (
        await getSink()
      ).appendBatch({
        sourceIds: batchData.store.sourceIds,
        targetIds: batchData.store.targetIds,
        edgeKinds: batchData.store.edgeKinds,
        metadata: batchData.store.metadata,
        nodePool: batchData.store.nodePool.toArray(),
        reasonPool: batchData.reasonPool,
        reasonIds: batchData.reasonIds,
      });
    }
  }

  // Drain any remaining buffered edges (e.g. when we broke early from the cap).
  const remainingBatch = proxy.takeStore();
  if (remainingBatch.store.edgeCount > 0) {
    await (
      await getSink()
    ).appendBatch({
      sourceIds: remainingBatch.store.sourceIds,
      targetIds: remainingBatch.store.targetIds,
      edgeKinds: remainingBatch.store.edgeKinds,
      metadata: remainingBatch.store.metadata,
      nodePool: remainingBatch.store.nodePool.toArray(),
      reasonPool: remainingBatch.reasonPool,
      reasonIds: remainingBatch.reasonIds,
    });
  }

  // Replay all spilled edge batches into the real graph.
  if (sink) {
    for await (const batch of sink.readAll()) {
      proxy.replayBatch(batch);
    }
    await sink.close();
  }

  astCache.clear();

  // Clear checkpoint on successful completion.
  try {
    await cpManager.clearLevelCheckpoint();
  } catch {
    // Ignore missing file.
  }

  if (isDev) {
    const elapsed = Date.now() - crossFileStart;
    const totalElapsed = Date.now() - pipelineStart;
    const reResolutionPct = totalElapsed > 0 ? ((elapsed / totalElapsed) * 100).toFixed(1) : '0';
    logger.info(
      `🔗 Cross-file re-resolution: ${crossFileResolved} candidates re-processed` +
        ` in ${elapsed}ms (${reResolutionPct}% of total ingestion time so far)`,
    );
  }
  syncLog(
    'crossFile',
    `Completed cross-file binding propagation: ${crossFileResolved} files re-processed in ${Date.now() - crossFileStart}ms`,
  );

  return crossFileResolved;
}
