/**
 * Unit coverage for incremental writeback error surfacing and bounded
 * duplicate-PK / store-corruption auto full-rebuild recovery in runFullAnalysis.
 *
 * Uses a real temp git repo + real meta.json / run-health.json on disk, with
 * LadybugDB I/O, FTS creation and pipeline execution mocked so failure
 * injection is exact and deterministic.
 */
import { execSync } from 'child_process';
import fs from 'fs/promises';
import path from 'path';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  getStoragePaths,
  saveMeta,
  loadMeta,
  INCREMENTAL_SCHEMA_VERSION,
} from '../../src/storage/repo-manager.js';
import { computeFileHashes } from '../../src/storage/file-hash.js';
import { createTempDir } from '../helpers/test-db.js';

const ORIG_GITNEXUS_HOME = process.env.GITNEXUS_HOME;

const DUP_PK_MESSAGE =
  'COPY failed for Function: Copy exception: Found duplicated primary key value ' +
  'Function:backend/src/eval/cgruns.ts:scoreOf, which violates the uniqueness constraint ' +
  'of the primary key column.';

afterEach(() => {
  vi.doUnmock('../../src/core/lbug/lbug-adapter.js');
  vi.doUnmock('../../src/core/search/fts-indexes.js');
  vi.doUnmock('../../src/core/ingestion/pipeline.js');
  vi.resetModules();
  vi.clearAllMocks();
  if (ORIG_GITNEXUS_HOME === undefined) delete process.env.GITNEXUS_HOME;
  else process.env.GITNEXUS_HOME = ORIG_GITNEXUS_HOME;
});

describe('isAutoRebuildableStoreError / isRecoverableRunFailure — duplicate PK classification', () => {
  it('classifies duplicate-PK / uniqueness violations as rebuildable and recoverable', async () => {
    const { isAutoRebuildableStoreError, isRecoverableRunFailure } =
      await import('../../src/core/run-analyze.js');
    expect(isAutoRebuildableStoreError(new Error(DUP_PK_MESSAGE))).toBe(true);
    expect(
      isAutoRebuildableStoreError(
        new Error('Runtime exception: Found duplicated primary key value X'),
      ),
    ).toBe(true);
    expect(isRecoverableRunFailure(new Error(DUP_PK_MESSAGE))).toBe(true);
  });

  it('keeps filesystem/checkpoint IO exclusions ahead of duplicate-PK classification', async () => {
    const { isAutoRebuildableStoreError } = await import('../../src/core/run-analyze.js');
    expect(
      isAutoRebuildableStoreError(
        new Error(`IO exception: Error renaming file lbug.wal: ${DUP_PK_MESSAGE}`),
      ),
    ).toBe(false);
    expect(isAutoRebuildableStoreError(new Error('EACCES: permission denied'))).toBe(false);
    expect(isAutoRebuildableStoreError(new Error('ENOSPC: no space left on device'))).toBe(false);
  });
});

describe('runFullAnalysis — incremental writeback error surfacing and 1-retry cap', () => {
  async function setupGitRepoWithMeta(opts?: { embeddings?: number }) {
    const tmp = await createTempDir();
    const repoPath = tmp.dbPath;
    process.env.GITNEXUS_HOME = path.join(repoPath, 'gn-home');
    await fs.mkdir(path.join(repoPath, 'src'), { recursive: true });
    await fs.writeFile(
      path.join(repoPath, 'src/lib.ts'),
      'export const scoreOf = (x: number) => x + 1;\n',
    );
    await fs.writeFile(
      path.join(repoPath, 'src/importer.ts'),
      "import { scoreOf } from './lib.js';\nexport const run = () => scoreOf(1);\n",
    );
    execSync('git init', { cwd: repoPath, stdio: 'pipe' });
    execSync('git -c user.name=t -c user.email=t@t -c commit.gpgsign=false add -A', {
      cwd: repoPath,
      stdio: 'pipe',
    });
    execSync('git -c user.name=t -c user.email=t@t -c commit.gpgsign=false commit -q -m init', {
      cwd: repoPath,
      stdio: 'pipe',
    });

    const { storagePath, lbugPath } = getStoragePaths(repoPath);
    await fs.mkdir(storagePath, { recursive: true });
    await fs.writeFile(lbugPath, 'placeholder-store', 'utf8');

    const hashes = await computeFileHashes(repoPath, ['src/lib.ts', 'src/importer.ts']);
    const fileHashes: Record<string, string> = {};
    for (const [k, v] of hashes) fileHashes[k] = v;
    fileHashes['src/lib.ts'] = 'stale-hash-before-edit';

    await saveMeta(storagePath, {
      repoPath,
      lastCommit: '0000000000000000000000000000000000000000',
      indexedAt: new Date().toISOString(),
      stats: { files: 2, nodes: 4, edges: 3, embeddings: opts?.embeddings ?? 0 },
      schemaVersion: INCREMENTAL_SCHEMA_VERSION,
      fileHashes,
    });
    return { tmp, repoPath, storagePath };
  }

  function mockPipeline(graphFiles: string[]) {
    const nodes = graphFiles.map((fp) => ({
      id: `File:${fp}`,
      label: 'File',
      properties: { name: path.basename(fp), filePath: fp },
    }));
    const graph = {
      nodes,
      relationships: [],
      forEachNode: (fn: (n: (typeof nodes)[number]) => void) => nodes.forEach(fn),
      iterNodes: () => nodes[Symbol.iterator](),
      iterRelationships: function* () {},
    };
    vi.doMock('../../src/core/ingestion/pipeline.js', () => ({
      runPipelineFromRepo: vi.fn(async (repoPath: string) => ({
        repoPath,
        graph,
        totalFileCount: graphFiles.length,
      })),
    }));
    return graph;
  }

  function mockAdapter(overrides: Record<string, unknown> = {}) {
    const loadGraphToLbug =
      (overrides.loadGraphToLbug as any) ??
      vi.fn(async () => ({ success: true, insertedRels: 0, skippedRels: 0, warnings: [] }));
    const replaceGraphTablesToLbug =
      (overrides.replaceGraphTablesToLbug as any) ??
      vi.fn(async () => ({ success: true, insertedRels: 0, skippedRels: 0, warnings: [] }));
    const executeWithReusedStatement = vi.fn(async () => undefined);
    const closeLbug = vi.fn(async () => undefined);
    vi.doMock('../../src/core/lbug/lbug-adapter.js', () => ({
      initLbug: vi.fn(async () => undefined),
      loadGraphToLbug,
      replaceGraphTablesToLbug,
      getLbugStats: vi.fn(async () => ({ nodes: 10, edges: 12 })),
      executeQuery: vi.fn(async () => []),
      executeWithReusedStatement,
      closeLbug,
      loadCachedEmbeddings: vi.fn(async () => ({
        embeddingNodeIds: new Set<string>(),
        embeddings: [],
      })),
      dropFTSIndex: vi.fn(async () => undefined),
      ...overrides,
    }));
    vi.doMock('../../src/core/search/fts-indexes.js', () => ({
      createSearchFTSIndexes: vi.fn(async () => undefined),
      verifySearchFTSIndexes: vi.fn(async () => []),
    }));
    return { loadGraphToLbug, replaceGraphTablesToLbug, executeWithReusedStatement, closeLbug };
  }

  it('incremental writeback via replaceGraphTablesToLbug succeeds with mode=incremental', async () => {
    const ctx = await setupGitRepoWithMeta();
    try {
      mockPipeline(['src/lib.ts', 'src/importer.ts']);
      const m = mockAdapter();
      const { runFullAnalysis } = await import('../../src/core/run-analyze.js');
      const res = await runFullAnalysis(
        ctx.repoPath,
        { skipAgentsMd: true, skipSkills: true },
        { onProgress: () => {} },
      );
      expect(res.alreadyUpToDate).toBeUndefined();
      expect(m.replaceGraphTablesToLbug).toHaveBeenCalledTimes(1);
      expect(m.loadGraphToLbug).not.toHaveBeenCalled();

      const meta = await loadMeta(ctx.storagePath);
      expect(meta?.incrementalInProgress).toBeUndefined();
      expect(meta?.fullRebuildInProgress).toBeUndefined();
      expect(meta?.fileHashes?.['src/lib.ts']).not.toBe('stale-hash-before-edit');
      const health = JSON.parse(
        await fs.readFile(path.join(ctx.storagePath, 'run-health.json'), 'utf8'),
      );
      expect(health).toMatchObject({ ok: true, mode: 'incremental' });
    } finally {
      await ctx.tmp.cleanup();
    }
  });

  it('surfaces non-rebuildable incremental writeback errors immediately without a full-rebuild retry and marks run-health unrecoverable', async () => {
    const ctx = await setupGitRepoWithMeta();
    try {
      mockPipeline(['src/lib.ts', 'src/importer.ts']);
      const m = mockAdapter({
        replaceGraphTablesToLbug: vi.fn(async () => {
          throw new Error('unrelated writeback failure: binder mismatch');
        }),
      });
      const { runFullAnalysis } = await import('../../src/core/run-analyze.js');
      await expect(
        runFullAnalysis(
          ctx.repoPath,
          { skipAgentsMd: true, skipSkills: true },
          { onProgress: () => {} },
        ),
      ).rejects.toThrow(/unrelated writeback failure: binder mismatch/);

      expect(m.replaceGraphTablesToLbug).toHaveBeenCalledTimes(1);
      expect(m.loadGraphToLbug).not.toHaveBeenCalled();

      const health = JSON.parse(
        await fs.readFile(path.join(ctx.storagePath, 'run-health.json'), 'utf8'),
      );
      expect(health).toMatchObject({
        ok: false,
        mode: 'incremental',
        recoverable: false,
        forceRecommended: false,
      });
      expect((await loadMeta(ctx.storagePath))?.incrementalInProgress).toBeDefined();
    } finally {
      await ctx.tmp.cleanup();
    }
  });

  it('duplicate PK on incremental writeback triggers exactly ONE clean full rebuild and leaves run-health ok:true', async () => {
    const ctx = await setupGitRepoWithMeta();
    try {
      mockPipeline(['src/lib.ts', 'src/importer.ts']);
      const m = mockAdapter({
        replaceGraphTablesToLbug: vi.fn(async () => {
          throw new Error(DUP_PK_MESSAGE);
        }),
      });
      const { runFullAnalysis } = await import('../../src/core/run-analyze.js');
      const logs: string[] = [];
      await runFullAnalysis(
        ctx.repoPath,
        { skipAgentsMd: true, skipSkills: true },
        { onProgress: () => {}, onLog: (l) => logs.push(l) },
      );

      expect(m.replaceGraphTablesToLbug).toHaveBeenCalledTimes(1);
      expect(m.loadGraphToLbug).toHaveBeenCalledTimes(1);
      expect(
        logs.some((l) => l.includes('Automatically wiping and rebuilding the full index')),
      ).toBe(true);

      const health = JSON.parse(
        await fs.readFile(path.join(ctx.storagePath, 'run-health.json'), 'utf8'),
      );
      expect(health).toMatchObject({ ok: true, mode: 'full' });
      const meta = await loadMeta(ctx.storagePath);
      expect(meta?.incrementalInProgress).toBeUndefined();
      expect(meta?.fullRebuildInProgress).toBeUndefined();
      expect(meta?.fileHashes?.['src/lib.ts']).not.toBe('stale-hash-before-edit');
    } finally {
      await ctx.tmp.cleanup();
    }
  });

  it('does NOT loop full rebuilds when the retry also hits duplicate PK; caps at 1 retry and writes recoverable run-health', async () => {
    const ctx = await setupGitRepoWithMeta();
    try {
      mockPipeline(['src/lib.ts', 'src/importer.ts']);
      const m = mockAdapter({
        replaceGraphTablesToLbug: vi.fn(async () => {
          throw new Error(DUP_PK_MESSAGE);
        }),
        loadGraphToLbug: vi.fn(async () => {
          throw new Error(DUP_PK_MESSAGE);
        }),
      });
      const { runFullAnalysis } = await import('../../src/core/run-analyze.js');
      await expect(
        runFullAnalysis(
          ctx.repoPath,
          { skipAgentsMd: true, skipSkills: true },
          { onProgress: () => {} },
        ),
      ).rejects.toThrow(/duplicated primary key/i);

      expect(m.replaceGraphTablesToLbug).toHaveBeenCalledTimes(1);
      expect(m.loadGraphToLbug).toHaveBeenCalledTimes(1);

      const health = JSON.parse(
        await fs.readFile(path.join(ctx.storagePath, 'run-health.json'), 'utf8'),
      );
      expect(health).toMatchObject({
        ok: false,
        mode: 'full',
        recoverable: true,
        forceRecommended: true,
      });
      expect((await loadMeta(ctx.storagePath))?.incrementalInProgress).toBeUndefined();
    } finally {
      await ctx.tmp.cleanup();
    }
  });

  it('never loops infinitely on a full (--force) rebuild that keeps failing with duplicate PK', async () => {
    const ctx = await setupGitRepoWithMeta();
    try {
      mockPipeline(['src/lib.ts', 'src/importer.ts']);
      const m = mockAdapter({
        loadGraphToLbug: vi.fn(async () => {
          throw new Error(DUP_PK_MESSAGE);
        }),
      });
      const { runFullAnalysis } = await import('../../src/core/run-analyze.js');
      await expect(
        runFullAnalysis(
          ctx.repoPath,
          { force: true, skipAgentsMd: true, skipSkills: true },
          { onProgress: () => {} },
        ),
      ).rejects.toThrow(/duplicated primary key/i);

      // At most initial full attempt + 1 rebuild retry.
      expect(m.loadGraphToLbug).toHaveBeenCalledTimes(2);
      expect(m.replaceGraphTablesToLbug).not.toHaveBeenCalled();
      const health = JSON.parse(
        await fs.readFile(path.join(ctx.storagePath, 'run-health.json'), 'utf8'),
      );
      expect(health).toMatchObject({
        ok: false,
        mode: 'full',
        recoverable: true,
        forceRecommended: true,
      });
    } finally {
      await ctx.tmp.cleanup();
    }
  });
});
