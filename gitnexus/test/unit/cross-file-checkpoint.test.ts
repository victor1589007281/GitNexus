import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { CrossFileCheckpointManager } from '../../src/core/ingestion/checkpoint/cross-file-checkpoint.js';

describe('CrossFileCheckpointManager', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'gitnexus-cp-'));
  });

  afterEach(() => {
    try {
      fs.rmSync(tmpDir, { recursive: true });
    } catch {
      // ignore
    }
  });

  describe('level checkpoint', () => {
    it('saves and loads level checkpoint with exportedTypeMap', async () => {
      const cp = new CrossFileCheckpointManager(tmpDir);
      const map = new Map<string, Map<string, string>>();
      map.set('a.ts', new Map([['x', 'number']]));
      map.set('b.ts', new Map([['y', 'string']]));

      await cp.saveLevelCheckpoint(2, map);
      const loaded = await cp.loadLevelCheckpoint();

      expect(loaded).toBeDefined();
      expect(loaded!.completedLevelIdx).toBe(2);
      expect(loaded!.exportedTypeMap.get('a.ts')).toEqual(new Map([['x', 'number']]));
      expect(loaded!.exportedTypeMap.get('b.ts')).toEqual(new Map([['y', 'string']]));
    });

    it('saves and loads level checkpoint with edgeSinkPath', async () => {
      const cp = new CrossFileCheckpointManager(tmpDir);
      const map = new Map<string, Map<string, string>>();
      await cp.saveLevelCheckpoint(3, map, '/tmp/edges.bin');
      const loaded = await cp.loadLevelCheckpoint();

      expect(loaded).toBeDefined();
      expect(loaded!.completedLevelIdx).toBe(3);
      expect(loaded!.edgeSinkPath).toBe('/tmp/edges.bin');
    });

    it('returns undefined when no checkpoint exists', async () => {
      const cp = new CrossFileCheckpointManager(tmpDir);
      const loaded = await cp.loadLevelCheckpoint();
      expect(loaded).toBeUndefined();
    });

    it('clears checkpoint', async () => {
      const cp = new CrossFileCheckpointManager(tmpDir);
      await cp.saveLevelCheckpoint(1, new Map());
      expect(await cp.loadLevelCheckpoint()).toBeDefined();

      await cp.clearLevelCheckpoint();
      expect(await cp.loadLevelCheckpoint()).toBeUndefined();
    });

    it('overwrites previous checkpoint', async () => {
      const cp = new CrossFileCheckpointManager(tmpDir);
      await cp.saveLevelCheckpoint(1, new Map([['a.ts', new Map([['x', 'T']])]]));
      await cp.saveLevelCheckpoint(4, new Map([['b.ts', new Map([['y', 'U']])]]));

      const loaded = await cp.loadLevelCheckpoint();
      expect(loaded!.completedLevelIdx).toBe(4);
      expect(loaded!.exportedTypeMap.has('b.ts')).toBe(true);
      expect(loaded!.exportedTypeMap.has('a.ts')).toBe(false);
    });
  });

  describe('batch progress', () => {
    it('tracks completed batches', async () => {
      const cp = new CrossFileCheckpointManager(tmpDir);
      const sinkPath = path.join(tmpDir, 'edges.bin');
      fs.writeFileSync(sinkPath, '');

      await cp.saveBatchProgress(0, sinkPath, 100);
      await cp.saveBatchProgress(2, sinkPath, 100);

      const { completed, remaining } = await cp.getRemainingBatches(
        sinkPath,
        Array.from({ length: 10 }, (_, i) => i),
        3,
      );

      expect(completed).toBe(2);
      // Batches: [0,1,2], [3,4,5], [6,7,8], [9]
      // Completed: 0, 2 → remaining: batch 1 ([3,4,5]), batch 3 ([9])
      expect(remaining).toHaveLength(2);
    });

    it('returns all batches when no progress exists', async () => {
      const cp = new CrossFileCheckpointManager(tmpDir);
      const sinkPath = path.join(tmpDir, 'edges.bin');
      fs.writeFileSync(sinkPath, '');

      const { completed, remaining } = await cp.getRemainingBatches(
        sinkPath,
        Array.from({ length: 5 }, (_, i) => i),
        2,
      );

      expect(completed).toBe(0);
      expect(remaining).toHaveLength(3); // [0,1], [2,3], [4]
    });
  });
});
