/**
 * ParseCheckpointManager — file-level checkpoint for the parse phase.
 *
 * Each file is parsed independently, making parse a natural fit for
 * per-file checkpointing.  Every 100 files we persist the completed
 * set so a crash mid-phase only loses the in-flight batch.
 *
 * @module
 */

import fs from 'node:fs/promises';
import path from 'node:path';
import crypto from 'node:crypto';

export interface ParseCheckpointState {
  readonly totalFiles: number;
  readonly completedFileIds: string[];
  readonly lastSavedAt: number;
}

const SAVE_INTERVAL = 100;

export class ParseCheckpointManager {
  private readonly checkpointDir: string;
  private completedFileIds: string[] = [];
  private dirty = false;

  constructor(checkpointDir: string) {
    this.checkpointDir = checkpointDir;
  }

  /** Register a single parsed file; writes checkpoint every SAVE_INTERVAL. */
  async onFileParsed(filePath: string, content: string): Promise<void> {
    const fileId = computeFileId(filePath, content);
    this.completedFileIds.push(fileId);
    this.dirty = true;

    if (this.completedFileIds.length % SAVE_INTERVAL === 0) {
      await this.flush();
    }
  }

  /** Persist current state to disk. */
  async flush(): Promise<void> {
    if (!this.dirty) return;
    const state: ParseCheckpointState = {
      totalFiles: this.completedFileIds.length,
      completedFileIds: [...this.completedFileIds],
      lastSavedAt: Date.now(),
    };
    const filePath = path.join(this.checkpointDir, 'parse-checkpoint.json');
    await fs.mkdir(this.checkpointDir, { recursive: true });
    const tmp = `${filePath}.tmp`;
    await fs.writeFile(tmp, JSON.stringify(state));
    await fs.rename(tmp, filePath);
    this.dirty = false;
  }

  /** Return files that have NOT yet been parsed. */
  async getRemainingFiles<T extends { path: string; content: string }>(
    allFiles: readonly T[],
  ): Promise<T[]> {
    const checkpointPath = path.join(this.checkpointDir, 'parse-checkpoint.json');
    let completedSet = new Set<string>();
    try {
      const raw = await fs.readFile(checkpointPath, 'utf-8');
      const state = JSON.parse(raw) as ParseCheckpointState;
      completedSet = new Set(state.completedFileIds);
    } catch {
      // No checkpoint yet — parse everything.
    }
    return allFiles.filter((f) => !completedSet.has(computeFileId(f.path, f.content)));
  }

  /** Clear checkpoint after phase completes successfully. */
  async clear(): Promise<void> {
    const checkpointPath = path.join(this.checkpointDir, 'parse-checkpoint.json');
    try {
      await fs.unlink(checkpointPath);
    } catch {
      // Ignore missing file.
    }
    this.completedFileIds = [];
    this.dirty = false;
  }
}

/** Deterministic file ID from path + content hash. */
export function computeFileId(filePath: string, content: string): string {
  const hash = crypto.createHash('sha256');
  hash.update(filePath);
  hash.update(content);
  return hash.digest('hex');
}
