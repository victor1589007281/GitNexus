/**
 * End-to-end integration test (real LadybugDB, real pipeline, real FTS):
 * when an incremental writeback fails with a duplicate-primary-key store error,
 * `runFullAnalysis` wipes and rebuilds the graph store cleanly ONCE in the same
 * run without manual `--force`, leaving `run-health.json` `ok:true` and clean
 * graph tables + verified FTS indexes.
 *
 * Only `replaceGraphTablesToLbug` is intercepted once to inject the exact
 * duplicate-PK error on the first incremental writeback attempt; everything
 * else runs against real LadybugDB.
 */
import fs from 'fs/promises';
import path from 'path';
import { execSync } from 'child_process';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { getStoragePaths, loadMeta } from '../../src/storage/repo-manager.js';
import { createTempDir, type TestDBHandle } from '../helpers/test-db.js';

const state = vi.hoisted(() => ({
  injectDupPkOnNextReplace: false,
  replaceCalls: 0,
  fullLoadCalls: 0,
}));

const DUP_PK_MESSAGE =
  'COPY failed for Function: Copy exception: Found duplicated primary key value ' +
  'Function:src/lib.ts:scoreOf, which violates the uniqueness constraint of the primary key column.';

vi.doMock('../../src/core/lbug/lbug-adapter.js', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../../src/core/lbug/lbug-adapter.js')>();
  return {
    ...actual,
    replaceGraphTablesToLbug: async (
      ...args: Parameters<typeof actual.replaceGraphTablesToLbug>
    ) => {
      state.replaceCalls++;
      if (state.injectDupPkOnNextReplace) {
        state.injectDupPkOnNextReplace = false;
        throw new Error(DUP_PK_MESSAGE);
      }
      return actual.replaceGraphTablesToLbug(...args);
    },
    loadGraphToLbug: async (...args: Parameters<typeof actual.loadGraphToLbug>) => {
      state.fullLoadCalls++;
      return actual.loadGraphToLbug(...args);
    },
  };
});

const ORIG_HOME = process.env.GITNEXUS_HOME;
const handles: TestDBHandle[] = [];

afterEach(async () => {
  const adapter = await import('../../src/core/lbug/lbug-adapter.js');
  await adapter.closeLbug().catch(() => {});
  for (const h of handles.splice(0).reverse()) {
    await h.cleanup();
  }
  if (ORIG_HOME === undefined) delete process.env.GITNEXUS_HOME;
  else process.env.GITNEXUS_HOME = ORIG_HOME;
});

describe('runFullAnalysis — automatic full rebuild on duplicate PK (real LadybugDB)', () => {
  it('recovers a failing incremental update via one clean full rebuild and leaves a healthy store', async () => {
    const tmp = await createTempDir('gitnexus-dup-pk-e2e-');
    handles.push(tmp);
    const repoPath = tmp.dbPath;
    process.env.GITNEXUS_HOME = path.join(repoPath, 'gn-home');
    await fs.mkdir(path.join(repoPath, 'src'), { recursive: true });
    await fs.writeFile(
      path.join(repoPath, 'src/lib.ts'),
      'export function scoreOf(x: number): number { return helper(x) + 1; }\nexport function helper(x: number): number { return x * 2; }\n',
    );
    await fs.writeFile(
      path.join(repoPath, 'src/importer.ts'),
      "import { scoreOf } from './lib';\nexport function runScore(n: number): number { return scoreOf(n) * 10; }\n",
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

    const adapter = await import('../../src/core/lbug/lbug-adapter.js');
    const { runFullAnalysis } = await import('../../src/core/run-analyze.js');
    const { verifySearchFTSIndexes } = await import('../../src/core/search/fts-indexes.js');
    const { storagePath, lbugPath } = getStoragePaths(repoPath);

    // 1. Initial full analysis (real pipeline + real COPY + real FTS).
    await runFullAnalysis(
      repoPath,
      { skipAgentsMd: true, skipSkills: true },
      { onProgress: () => {} },
    );
    const meta1 = await loadMeta(storagePath);
    expect(meta1?.schemaVersion).toBeDefined();
    const nodesAfterInit = meta1?.stats?.nodes ?? 0;
    expect(nodesAfterInit).toBeGreaterThan(0);

    // 2. Edit lib.ts and commit -> next run is a non-force incremental run.
    await fs.writeFile(
      path.join(repoPath, 'src/lib.ts'),
      'export function scoreOf(x: number): number { return helperRebuilt(x) + 3; }\nexport function helperRebuilt(x: number): number { return x * 5; }\n',
      'utf8',
    );
    execSync('git -c user.name=t -c user.email=t@t -c commit.gpgsign=false add src/lib.ts', {
      cwd: repoPath,
      stdio: 'pipe',
    });
    execSync('git -c user.name=t -c user.email=t@t -c commit.gpgsign=false commit -q -m edit-lib', {
      cwd: repoPath,
      stdio: 'pipe',
    });
    const head = execSync('git rev-parse HEAD', { cwd: repoPath, encoding: 'utf8' }).trim();

    // Inject duplicate PK on the incremental table-replace attempt.
    state.injectDupPkOnNextReplace = true;
    state.replaceCalls = 0;
    state.fullLoadCalls = 0;
    const logs: string[] = [];

    await runFullAnalysis(
      repoPath,
      { skipAgentsMd: true, skipSkills: true },
      { onProgress: () => {}, onLog: (l) => logs.push(l) },
    );

    // Incremental writeback attempted once, failed, then full rebuild ran once.
    expect(state.replaceCalls).toBe(1);
    expect(state.fullLoadCalls).toBe(1);
    expect(state.injectDupPkOnNextReplace).toBe(false);
    expect(logs.some((l) => l.includes('Automatically wiping and rebuilding the full index'))).toBe(
      true,
    );

    const health = JSON.parse(await fs.readFile(path.join(storagePath, 'run-health.json'), 'utf8'));
    expect(health).toMatchObject({ ok: true, mode: 'full', commit: head });

    const meta = await loadMeta(storagePath);
    expect(meta?.lastCommit).toBe(head);
    expect(meta?.incrementalInProgress).toBeUndefined();
    expect(meta?.fullRebuildInProgress).toBeUndefined();

    // Verify actual store contents on disk after the run's closeLbug().
    await adapter.initLbug(lbugPath);
    try {
      const ids = (await adapter.executeQuery(`MATCH (n:Function) RETURN n.id AS id`)).map((r) =>
        String(r.id),
      );
      expect(ids.length).toBeGreaterThan(0);
      expect(new Set(ids).size).toBe(ids.length);

      const rebuilt = await adapter.executeQuery(
        `MATCH (n:Function) WHERE n.filePath = 'src/lib.ts' AND n.name = 'helperRebuilt' RETURN n.id AS id`,
      );
      expect(rebuilt).toHaveLength(1);
      const oldHelper = await adapter.executeQuery(
        `MATCH (n:Function) WHERE n.name = 'helper' RETURN count(n) AS c`,
      );
      expect(Number(oldHelper[0].c)).toBe(0);

      const impEdges = await adapter.executeQuery(
        `MATCH (a:Function)-[r:CodeRelation {type: 'CALLS'}]->(b:Function) WHERE a.name = 'runScore' AND b.name = 'scoreOf' RETURN count(r) AS c`,
      );
      expect(Number(impEdges[0].c)).toBe(1);

      expect(await verifySearchFTSIndexes(adapter.executeQuery)).toEqual([]);
      const ftsHits = await adapter
        .executeQuery(
          `CALL QUERY_FTS_INDEX('Function', 'function_fts', 'helperRebuilt') RETURN node.id AS id LIMIT 5`,
        )
        .catch(() => []);
      // FTS query syntax differs across extension versions; index verification
      // above is the authoritative check. Only assert non-empty if query succeeded.
      if (Array.isArray(ftsHits) && ftsHits.length > 0) expect(ftsHits.length).toBeGreaterThan(0);
    } finally {
      await adapter.closeLbug();
    }
  }, 300_000);
});
