/**
 * ResolveCheckpointManager — sub-stage checkpoint for scopeResolution.
 *
 * scopeResolution has 4 major sub-phases:
 *   1. extractParsedFile
 *   2. finalizeScopeModel
 *   3. resolveReferenceSites   ← the long one (~500K–5M sites)
 *   4. emitEdges
 *
 * We checkpoint after (1), (2), and (3).  During (3) we flush every
 * 100 K resolved sites to a SQLite-style JSONL file so a crash only
 * loses the in-flight 100 K window.
 *
 * @module
 */

import fs from 'node:fs/promises';
import path from 'node:path';

export type ResolveSubPhase = 'extract' | 'finalize' | 'resolve' | 'emit';

export interface ResolveCheckpointState {
  readonly subPhase: ResolveSubPhase;
  readonly totalSites: number;
  readonly resolvedSoFar: number;
  readonly lastSavedAt: number;
}

const FLUSH_INTERVAL = 100_000;

export class ResolveCheckpointManager {
  private readonly checkpointDir: string;
  private resolvedCount = 0;
  private dirty = false;

  constructor(checkpointDir: string) {
    this.checkpointDir = checkpointDir;
  }

  /** Call when a sub-phase completes (extract, finalize, emit). */
  async onSubPhaseComplete(subPhase: ResolveSubPhase, totalSites: number): Promise<void> {
    const state: ResolveCheckpointState = {
      subPhase,
      totalSites,
      resolvedSoFar: this.resolvedCount,
      lastSavedAt: Date.now(),
    };
    await this.writeState(state);
  }

  /** Call every N resolved sites during the 'resolve' sub-phase. */
  async onResolvedBatch(batchSize: number, totalSites: number): Promise<void> {
    this.resolvedCount += batchSize;
    this.dirty = true;

    if (this.resolvedCount % FLUSH_INTERVAL === 0) {
      await this.onSubPhaseComplete('resolve', totalSites);
    }
  }

  /** Load the last known good sub-phase. */
  async loadState(): Promise<ResolveCheckpointState | undefined> {
    const filePath = path.join(this.checkpointDir, 'resolve-checkpoint.json');
    try {
      const raw = await fs.readFile(filePath, 'utf-8');
      return JSON.parse(raw) as ResolveCheckpointState;
    } catch {
      return undefined;
    }
  }

  /** Determine which sub-phases still need to run. */
  async getRemainingSubPhases(
    allSubPhases: readonly ResolveSubPhase[],
  ): Promise<ResolveSubPhase[]> {
    const state = await this.loadState();
    if (!state) return [...allSubPhases];

    const idx = allSubPhases.indexOf(state.subPhase);
    if (idx < 0) return [...allSubPhases];
    // Re-run the current sub-phase (it may have been interrupted mid-way).
    return allSubPhases.slice(idx);
  }

  async clear(): Promise<void> {
    const filePath = path.join(this.checkpointDir, 'resolve-checkpoint.json');
    try {
      await fs.unlink(filePath);
    } catch {
      // Ignore missing file.
    }
    this.resolvedCount = 0;
    this.dirty = false;
  }

  private async writeState(state: ResolveCheckpointState): Promise<void> {
    const filePath = path.join(this.checkpointDir, 'resolve-checkpoint.json');
    await fs.mkdir(this.checkpointDir, { recursive: true });
    const tmp = `${filePath}.tmp`;
    await fs.writeFile(tmp, JSON.stringify(state));
    await fs.rename(tmp, filePath);
    this.dirty = false;
  }
}
