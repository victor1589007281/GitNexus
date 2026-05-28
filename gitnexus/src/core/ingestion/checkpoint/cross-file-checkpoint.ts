/**
 * CrossFileCheckpointManager — batch-level and level-level checkpoint for
 * cross-file binding propagation.
 *
 * crossFile processes files in topological batches/levels.  If the phase
 * crashes after level N, only levels > N need to be re-run.  Edge data is
 * already safe on disk because FileEdgeSink appends incrementally.
 *
 * @module
 */

import fs from 'node:fs/promises';
import path from 'node:path';
import { FileEdgeSink } from '../graph/file-edge-sink.js';

export interface CrossFileCheckpointState {
  readonly totalFiles: number;
  readonly batchSize: number;
  readonly completedBatchIds: number[];
  readonly edgeSinkPath: string;
}

interface ProgressJson {
  completedBatchIds: number[];
  totalFiles: number;
}

interface LevelCheckpointJson {
  completedLevelIdx: number;
  exportedTypeMap: Record<string, Record<string, string>>;
  edgeSinkPath?: string;
}

const BATCH_SIZE = 500;
const LEVEL_CHECKPOINT_NAME = 'crossfile-level.json';

export class CrossFileCheckpointManager {
  private readonly checkpointDir: string;

  constructor(checkpointDir: string) {
    this.checkpointDir = checkpointDir;
  }

  /** Record that `batchId` has completed and its edges are in `edgeSinkPath`. */
  async saveBatchProgress(
    batchId: number,
    edgeSinkPath: string,
    totalFiles: number,
  ): Promise<void> {
    const progressPath = this.progressPath(edgeSinkPath);

    let existing: ProgressJson = { completedBatchIds: [], totalFiles };
    try {
      const raw = await fs.readFile(progressPath, 'utf-8');
      existing = JSON.parse(raw) as ProgressJson;
    } catch {
      // No existing progress file — start fresh.
    }

    const completedBatchIds = [...existing.completedBatchIds, batchId];
    const updated: ProgressJson = { completedBatchIds, totalFiles };
    const tmp = `${progressPath}.tmp`;
    await fs.writeFile(tmp, JSON.stringify(updated));
    await fs.rename(tmp, progressPath);
  }

  /** Return how many batches are already done and the remaining file batches. */
  async getRemainingBatches<T>(
    edgeSinkPath: string,
    allFiles: readonly T[],
    batchSize = BATCH_SIZE,
  ): Promise<{ completed: number; remaining: T[][]; edgeSinkPath: string }> {
    const progressPath = this.progressPath(edgeSinkPath);
    let completedBatchIds: number[] = [];
    try {
      const raw = await fs.readFile(progressPath, 'utf-8');
      const parsed = JSON.parse(raw) as ProgressJson;
      completedBatchIds = parsed.completedBatchIds;
    } catch {
      // No progress file — nothing completed yet.
    }

    const completedSet = new Set(completedBatchIds);
    const allBatches = chunk(allFiles, batchSize);
    const remaining = allBatches.filter((_, i) => !completedSet.has(i));
    return { completed: completedSet.size, remaining, edgeSinkPath };
  }

  /** Re-create a FileEdgeSink that appends to an existing file. */
  recoverEdgeSink(edgeSinkPath: string): FileEdgeSink {
    return FileEdgeSink.openExisting(edgeSinkPath);
  }

  // ─── Level-level checkpoint (for topological level propagation) ─────────────

  /** Save checkpoint after a topological level completes. */
  async saveLevelCheckpoint(
    levelIdx: number,
    exportedTypeMap: Map<string, Map<string, string>>,
    edgeSinkPath?: string,
  ): Promise<void> {
    const checkpointPath = path.join(this.checkpointDir, LEVEL_CHECKPOINT_NAME);
    const data: LevelCheckpointJson = {
      completedLevelIdx: levelIdx,
      exportedTypeMap: serializeExportedTypeMap(exportedTypeMap),
      edgeSinkPath,
    };
    await fs.mkdir(this.checkpointDir, { recursive: true });
    const tmp = `${checkpointPath}.tmp`;
    await fs.writeFile(tmp, JSON.stringify(data));
    await fs.rename(tmp, checkpointPath);
  }

  /** Load level-level checkpoint if it exists. */
  async loadLevelCheckpoint(): Promise<
    | {
        completedLevelIdx: number;
        exportedTypeMap: Map<string, Map<string, string>>;
        edgeSinkPath?: string;
      }
    | undefined
  > {
    const checkpointPath = path.join(this.checkpointDir, LEVEL_CHECKPOINT_NAME);
    try {
      const raw = await fs.readFile(checkpointPath, 'utf-8');
      const parsed = JSON.parse(raw) as LevelCheckpointJson;
      const exportedTypeMap = new Map<string, Map<string, string>>();
      for (const [fp, exports] of Object.entries(parsed.exportedTypeMap)) {
        exportedTypeMap.set(fp, new Map(Object.entries(exports)));
      }
      return {
        completedLevelIdx: parsed.completedLevelIdx,
        exportedTypeMap,
        edgeSinkPath: parsed.edgeSinkPath,
      };
    } catch {
      return undefined;
    }
  }

  /** Remove level-level checkpoint on successful completion. */
  async clearLevelCheckpoint(): Promise<void> {
    const checkpointPath = path.join(this.checkpointDir, LEVEL_CHECKPOINT_NAME);
    try {
      await fs.unlink(checkpointPath);
    } catch {
      // Ignore missing file.
    }
  }

  private progressPath(edgeSinkPath: string): string {
    return `${edgeSinkPath}.progress.json`;
  }
}

function chunk<T>(arr: readonly T[], size: number): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < arr.length; i += size) {
    out.push(arr.slice(i, i + size));
  }
  return out;
}

function serializeExportedTypeMap(
  map: Map<string, Map<string, string>>,
): Record<string, Record<string, string>> {
  const obj: Record<string, Record<string, string>> = {};
  for (const [fp, exports] of map) {
    const exportsObj: Record<string, string> = {};
    for (const [name, type] of exports) {
      exportsObj[name] = type;
    }
    obj[fp] = exportsObj;
  }
  return obj;
}
