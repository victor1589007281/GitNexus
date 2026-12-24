/**
 * Real LadybugDB integration tests for the incremental writeback storage fix.
 *
 * Root cause covered here:
 * LadybugDB 0.18.2 bulk `COPY` after `DETACH DELETE` corrupts string columns
 * read by sequential `SCAN_NODE_TABLE` scans while PK hash-index point lookups
 * still work. Corrupted rows scan with `filePath = ''`, so
 * `deleteNodesForFile` misses them and the next writeback fails with
 * `Found duplicated primary key value ...`.
 *
 * These tests never touch a live repo index — every DB lives in a fresh
 * `/tmp/gitnexus-test-*` directory that is closed and deleted afterwards.
 */
import fs from 'fs/promises';
import path from 'path';
import { execSync } from 'child_process';
import lbug from '@ladybugdb/core';
import { afterEach, describe, expect, it } from 'vitest';
import {
  initLbug,
  loadGraphToLbug,
  replaceGraphTablesToLbug,
  deleteNodesForFile,
  executeQuery,
  executeWithReusedStatement,
  closeLbug,
  getDatabase,
} from '../../src/core/lbug/lbug-adapter.js';
import {
  createSearchFTSIndexes,
  verifySearchFTSIndexes,
} from '../../src/core/search/fts-indexes.js';
import { EMBEDDING_DIMS } from '../../src/core/lbug/schema.js';
import { getStoragePaths, loadMeta } from '../../src/storage/repo-manager.js';
import { createTempDir, type TestDBHandle } from '../helpers/test-db.js';

interface RawGraph {
  nodes: Array<{ id: string; label: string; properties: Record<string, unknown> }>;
  relationships: Array<{
    id: string;
    sourceId: string;
    targetId: string;
    type: string;
    confidence: number;
    reason: string;
    step: number;
  }>;
  iterNodes: () => IterableIterator<{
    id: string;
    label: string;
    properties: Record<string, unknown>;
  }>;
  iterRelationships: () => IterableIterator<RawGraph['relationships'][number]>;
}

const buildRawGraph = (
  fileCount: number,
  fnsPerFile: number,
  tag: string,
  importerFile: string,
): RawGraph => {
  const nodes: RawGraph['nodes'] = [];
  const relationships: RawGraph['relationships'] = [];
  const addRel = (sourceId: string, targetId: string, type: string, reason: string) => {
    relationships.push({
      id: `rel:${sourceId}->${targetId}:${type}:${reason}`,
      sourceId,
      targetId,
      type,
      confidence: 1,
      reason,
      step: 0,
    });
  };

  for (let f = 0; f < fileCount; f++) {
    const fp = `src/file_${f}.ts`;
    nodes.push({
      id: `File:${fp}`,
      label: 'File',
      properties: { name: `file_${f}.ts`, filePath: fp },
    });
    for (let i = 0; i < fnsPerFile; i++) {
      const id = `Function:${fp}:fn${i}`;
      nodes.push({
        id,
        label: 'Function',
        properties: {
          name: `fn${i}`,
          filePath: fp,
          startLine: i * 3 + 1,
          endLine: i * 3 + 2,
          isExported: true,
          content: `// 中文注释 ${tag}\nexport function fn${i}() { return ${i}; }`,
          description: `desc-${tag}-${f}-${i}`,
        },
      });
      addRel(`File:${fp}`, id, 'DEFINES', `defines-${tag}`);
    }
  }

  // Target file with scoreOf (mirrors Function:...:cgruns.ts:scoreOf PK collision).
  const targetFp = 'backend/src/eval/cgruns.ts';
  const targetId = `Function:${targetFp}:scoreOf`;
  nodes.push({
    id: `File:${targetFp}`,
    label: 'File',
    properties: { name: 'cgruns.ts', filePath: targetFp },
  });
  nodes.push({
    id: targetId,
    label: 'Function',
    properties: {
      name: 'scoreOf',
      filePath: targetFp,
      startLine: 1,
      endLine: 5,
      isExported: true,
      content: `// ${tag}\nexport function scoreOf() { return 1; }`,
      description: `scoreOf-${tag}`,
    },
  });
  addRel(`File:${targetFp}`, targetId, 'DEFINES', `defines-${tag}`);

  // Unchanged importer file (kept in the write set / graph without being edited).
  nodes.push({
    id: `File:${importerFile}`,
    label: 'File',
    properties: { name: path.basename(importerFile), filePath: importerFile },
  });
  const importerFn = `Function:${importerFile}:caller`;
  nodes.push({
    id: importerFn,
    label: 'Function',
    properties: {
      name: 'caller',
      filePath: importerFile,
      startLine: 1,
      endLine: 4,
      isExported: true,
      content: `import { scoreOf } from './cgruns'; // ${tag}`,
      description: `caller-${tag}`,
    },
  });
  addRel(`File:${importerFile}`, importerFn, 'DEFINES', `defines-${tag}`);
  addRel(importerFn, targetId, 'CALLS', `calls-${tag}`);

  // Cross-file CALLS edges from each file's fn0 to scoreOf so importer/cross-file
  // edges are exercised across labels and directories.
  for (let f = 0; f < fileCount; f++) {
    addRel(`Function:src/file_${f}.ts:fn0`, targetId, 'CALLS', `cross-${tag}`);
  }

  return {
    nodes,
    relationships,
    iterNodes: function* () {
      yield* nodes;
    },
    iterRelationships: function* () {
      yield* relationships;
    },
  };
};

const toEmbeddingsLiteral = () => `[${Array(EMBEDDING_DIMS).fill('0.01').join(',')}]`;

const runRawQuery = async (cy: string): Promise<void> => {
  const conn = new lbug.Connection(getDatabase()!);
  try {
    const res = await conn.query(cy);
    for (const r of Array.isArray(res) ? res : [res]) {
      await r.getAll();
      await r.close?.();
    }
  } finally {
    await conn.close?.();
  }
};

const ORIG_HOME = process.env.GITNEXUS_HOME;
const tempHandles: TestDBHandle[] = [];

const newTempDir = async (): Promise<TestDBHandle> => {
  const t = await createTempDir();
  tempHandles.push(t);
  return t;
};

afterEach(async () => {
  await closeLbug().catch(() => {});
  for (const t of tempHandles.splice(0).reverse()) {
    await t.cleanup();
  }
  if (ORIG_HOME === undefined) delete process.env.GITNEXUS_HOME;
  else process.env.GITNEXUS_HOME = ORIG_HOME;
});

describe('replaceGraphTablesToLbug — clean full-graph table replacement (real LadybugDB)', () => {
  it('never hits duplicate PK and replaces importer nodes/edges cleanly across rounds even after DETACH DELETE cycles', async () => {
    const tmp = await newTempDir();
    const lbugPath = path.join(tmp.dbPath, 'lbug');
    const storagePath = path.join(tmp.dbPath, 'storage');
    const repoPath = tmp.dbPath;
    await fs.mkdir(storagePath, { recursive: true });
    const importerFile = 'src/importer_unchanged.ts';

    await initLbug(lbugPath);
    const g0 = buildRawGraph(90, 30, 'init', importerFile);
    await loadGraphToLbug(g0 as never, repoPath, storagePath);
    await createSearchFTSIndexes();

    for (let round = 1; round <= 4; round++) {
      // Dirty the store with real DETACH DELETEs on scattered files + importer
      // files (the exact precondition of the LadybugDB COPY corruption bug),
      // and also load a partial subgraph over a subset of those deleted files.
      for (let f = 0; f < 90; f += 3) {
        await deleteNodesForFile(`src/file_${f}.ts`);
      }
      await deleteNodesForFile(importerFile);
      await deleteNodesForFile('backend/src/eval/cgruns.ts');
      const partialFiles = new Set([
        'src/file_0.ts',
        'src/file_3.ts',
        importerFile,
        'backend/src/eval/cgruns.ts',
      ]);
      const partial = buildRawGraph(90, 30, `dirty${round}`, importerFile);
      const pNodes = partial.nodes.filter((n) =>
        partialFiles.has(String(n.properties.filePath ?? '')),
      );
      const pIds = new Set(pNodes.map((n) => n.id));
      const pRels = partial.relationships.filter(
        (r) => pIds.has(r.sourceId) && pIds.has(r.targetId),
      );
      const partialOnly: RawGraph = {
        nodes: pNodes,
        relationships: pRels,
        iterNodes: function* () {
          yield* pNodes;
        },
        iterRelationships: function* () {
          yield* pRels;
        },
      };
      // Legacy append-style COPY after DETACH DELETE (may itself fail or leave
      // stale/corrupted rows — that's the pre-existing dirty store we recover from).
      await loadGraphToLbug(partialOnly as never, repoPath, storagePath).catch(() => {});

      // New table-replace writeback over the full graph containing the
      // unchanged importer file.
      const full = buildRawGraph(90, 30, `round${round}`, importerFile);
      await replaceGraphTablesToLbug(full as never, repoPath, storagePath);
      await createSearchFTSIndexes();

      const expectedFunctions = 90 * 30 + 1 + 1; // + scoreOf + importer caller
      const fnStat = (
        await executeQuery(
          `MATCH (n:Function) RETURN count(n) AS c, sum(CASE WHEN size(n.id) > 0 AND size(n.filePath) > 0 AND size(n.name) > 0 THEN 1 ELSE 0 END) AS ok`,
        )
      )[0];
      expect(Number(fnStat.c)).toBe(expectedFunctions);
      expect(Number(fnStat.ok)).toBe(expectedFunctions);

      const ids = (await executeQuery(`MATCH (n:Function) RETURN n.id AS id`)).map((r) =>
        String(r.id),
      );
      expect(new Set(ids).size).toBe(expectedFunctions);

      // Importer node was replaced (description has current round tag), exactly once.
      const imp = await executeQuery(
        `MATCH (n:Function) WHERE n.filePath = '${importerFile}' RETURN count(n) AS c, n.description AS d`,
      );
      expect(imp).toHaveLength(1);
      expect(Number(imp[0].c)).toBe(1);
      expect(String(imp[0].d)).toBe(`caller-round${round}`);

      const scoreRows = await executeQuery(
        `MATCH (n:Function) WHERE n.filePath = 'backend/src/eval/cgruns.ts' RETURN n.name AS name, n.description AS d`,
      );
      expect(scoreRows).toHaveLength(1);
      expect(String(scoreRows[0].d)).toBe(`scoreOf-round${round}`);

      // Exact CALLS edge count: 90 cross-file + 1 importer->scoreOf = 91, plus DEFINES edges.
      const relStat = (
        await executeQuery(
          `MATCH ()-[r:CodeRelation]->() RETURN count(r) AS c, sum(CASE WHEN size(r.type) > 0 THEN 1 ELSE 0 END) AS ok`,
        )
      )[0];
      const expectedEdges = full.relationships.length;
      expect(Number(relStat.c)).toBe(expectedEdges);
      expect(Number(relStat.ok)).toBe(expectedEdges);

      const impEdges = await executeQuery(
        `MATCH (a:Function)-[r:CodeRelation]->(b:Function) WHERE a.filePath = '${importerFile}' AND b.name = 'scoreOf' RETURN count(r) AS c, r.reason AS reason`,
      );
      expect(Number(impEdges[0].c)).toBe(1);
      expect(String(impEdges[0].reason)).toBe(`calls-round${round}`);

      const missing = await verifySearchFTSIndexes(executeQuery);
      expect(missing).toEqual([]);
    }
  }, 180_000);

  it('replaceGraphTablesToLbug preserves CodeEmbedding rows by default and clears on request', async () => {
    const tmp = await newTempDir();
    const lbugPath = path.join(tmp.dbPath, 'lbug');
    const storagePath = path.join(tmp.dbPath, 'storage');
    await fs.mkdir(storagePath, { recursive: true });
    await initLbug(lbugPath);
    const g = buildRawGraph(3, 5, 'e0', 'src/imp.ts');
    await loadGraphToLbug(g as never, tmp.dbPath, storagePath);
    await executeQuery(
      `CREATE (e:CodeEmbedding {id: 'emb1', nodeId: 'Function:src/imp.ts:caller', chunkIndex: 0, startLine: 1, endLine: 2, embedding: ${toEmbeddingsLiteral()}, contentHash: 'h1'})`,
    );

    await replaceGraphTablesToLbug(g as never, tmp.dbPath, storagePath);
    let cnt = await executeQuery(`MATCH (e:CodeEmbedding) RETURN count(e) AS c`);
    expect(Number(cnt[0].c)).toBe(1);

    await replaceGraphTablesToLbug(g as never, tmp.dbPath, storagePath, undefined, {
      clearEmbeddings: true,
    });
    cnt = await executeQuery(`MATCH (e:CodeEmbedding) RETURN count(e) AS c`);
    expect(Number(cnt[0].c)).toBe(0);
  }, 60_000);
});

describe('deleteNodesForFile — error surfacing and embedding cleanup', () => {
  it('returns {deletedNodes: 0} for nonexistent path and deletes matching node + its CodeEmbedding rows', async () => {
    const tmp = await newTempDir();
    const lbugPath = path.join(tmp.dbPath, 'lbug');
    const storagePath = path.join(tmp.dbPath, 'storage');
    await fs.mkdir(storagePath, { recursive: true });
    await initLbug(lbugPath);
    await loadGraphToLbug(
      buildRawGraph(2, 5, 'd0', 'src/imp.ts') as never,
      tmp.dbPath,
      storagePath,
    );

    await executeWithReusedStatement(
      `CREATE (e:CodeEmbedding {id: $id, nodeId: $nodeId, chunkIndex: 0, startLine: 1, endLine: 2, embedding: $embedding, contentHash: 'h'})`,
      [
        {
          id: 'emb-del',
          nodeId: 'Function:src/file_1.ts:fn0',
          embedding: Array(EMBEDDING_DIMS).fill(0.02),
        },
        {
          id: 'emb-keep',
          nodeId: 'Function:src/file_0.ts:fn0',
          embedding: Array(EMBEDDING_DIMS).fill(0.03),
        },
      ],
    );

    const r = await deleteNodesForFile('src/file_1.ts');
    // 5 Function nodes + 1 File node carry filePath === 'src/file_1.ts'.
    expect(r.deletedNodes).toBe(6);
    const cnt = await executeQuery(
      `MATCH (n:Function) WHERE n.filePath = 'src/file_1.ts' RETURN count(n) AS c`,
    );
    expect(Number(cnt[0].c)).toBe(0);
    const embRows = await executeQuery(`MATCH (e:CodeEmbedding) RETURN e.id AS id`);
    expect(embRows.map((e) => e.id)).toEqual(['emb-keep']);

    const nonexistent = await deleteNodesForFile('src/absolutely-missing.ts');
    expect(nonexistent).toEqual({ deletedNodes: 0 });
  }, 60_000);

  it('rethrows DETACH DELETE / query failures instead of silently swallowing them', async () => {
    const tmp = await newTempDir();
    const lbugPath = path.join(tmp.dbPath, 'lbug');
    await fs.mkdir(path.join(tmp.dbPath, 'storage'), { recursive: true });
    await initLbug(lbugPath);
    // Recreate `Function` WITHOUT `filePath` so the per-file delete query fails
    // with a non-missing-table Binder error that must NOT be swallowed.
    await runRawQuery('DROP TABLE CodeRelation');
    await runRawQuery('DROP TABLE Function');
    await runRawQuery('CREATE NODE TABLE Function (id STRING, name STRING, PRIMARY KEY (id))');

    await expect(deleteNodesForFile('src/file_0.ts')).rejects.toThrow(
      /deleteNodesForFile\(src\/file_0\.ts\) failed on Function:/,
    );
  }, 60_000);
});

describe('runFullAnalysis — repeated non-force incremental updates with unchanged importer (real DB)', () => {
  it('succeeds without duplicate PK, replaces changed nodes/edges and keeps importer intact', async () => {
    const tmp = await newTempDir();
    const repoPath = tmp.dbPath;
    process.env.GITNEXUS_HOME = path.join(repoPath, 'gn-home');
    await fs.mkdir(path.join(repoPath, 'src'), { recursive: true });
    await fs.writeFile(
      path.join(repoPath, 'src/lib.ts'),
      'export function scoreOf(x: number): number { return helperOld(x) + 1; }\nexport function helperOld(x: number): number { return x * 2; }\n',
    );
    await fs.writeFile(
      path.join(repoPath, 'src/importer.ts'),
      "import { scoreOf } from './lib';\nexport function runScore(n: number): number { return scoreOf(n) * 10; }\n",
    );
    await fs.writeFile(
      path.join(repoPath, 'src/secondImporter.ts'),
      "import { scoreOf } from './lib';\nexport function runSecond(n: number): number { return scoreOf(n) + 7; }\n",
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

    const { runFullAnalysis } = await import('../../src/core/run-analyze.js');
    const cb = { onProgress: () => {} };

    const first = await runFullAnalysis(repoPath, { skipAgentsMd: true, skipSkills: true }, cb);
    expect(first.alreadyUpToDate).toBeUndefined();
    const { storagePath, lbugPath } = getStoragePaths(repoPath);
    const meta1 = await loadMeta(storagePath);
    const baseNodeCount = meta1!.stats?.nodes ?? 0;

    // Two incremental updates to `src/lib.ts` ONLY; both importers stay untouched.
    for (const round of [1, 2]) {
      const libSrc =
        round === 1
          ? 'export function scoreOf(x: number): number { return helperNew(x) + 2; }\nexport function helperNew(x: number): number { return x * 3; }\n'
          : 'export function scoreOf(x: number): number { return helperNew(x) + 5; }\nexport function helperNew(x: number): number { return x * 4; }\nexport function addedFnRound2(): number { return 42; }\n';
      await fs.writeFile(path.join(repoPath, 'src/lib.ts'), libSrc, 'utf8');
      execSync(`git -c user.name=t -c user.email=t@t -c commit.gpgsign=false add src/lib.ts`, {
        cwd: repoPath,
        stdio: 'pipe',
      });
      execSync(
        `git -c user.name=t -c user.email=t@t -c commit.gpgsign=false commit -q -m inc${round}`,
        { cwd: repoPath, stdio: 'pipe' },
      );

      const r = await runFullAnalysis(repoPath, { skipAgentsMd: true, skipSkills: true }, cb);
      expect(r.alreadyUpToDate).toBeUndefined();

      const health = JSON.parse(
        await fs.readFile(path.join(storagePath, 'run-health.json'), 'utf8'),
      );
      expect(health.ok).toBe(true);
      expect(health.mode).toBe('incremental');
      expect(health.recoverable).toBeUndefined();

      const meta = await loadMeta(storagePath);
      expect(meta?.incrementalInProgress).toBeUndefined();
      expect(meta?.fullRebuildInProgress).toBeUndefined();

      await initLbug(lbugPath);
      try {
        const fnIds = (await executeQuery(`MATCH (n:Function) RETURN n.id AS id`)).map((row) =>
          String(row.id),
        );
        expect(new Set(fnIds).size).toBe(fnIds.length);

        const fpScan = (
          await executeQuery(
            `MATCH (n:Function) RETURN count(n) AS c, sum(CASE WHEN size(n.filePath) > 0 AND size(n.name) > 0 THEN 1 ELSE 0 END) AS ok`,
          )
        )[0];
        expect(Number(fpScan.c)).toBeGreaterThan(0);
        expect(Number(fpScan.ok)).toBe(Number(fpScan.c));

        const oldHelper = await executeQuery(
          `MATCH (n:Function) WHERE n.name = 'helperOld' RETURN count(n) AS c`,
        );
        expect(Number(oldHelper[0].c)).toBe(0);
        const newHelper = await executeQuery(
          `MATCH (n:Function) WHERE n.filePath = 'src/lib.ts' AND n.name = 'helperNew' RETURN count(n) AS c`,
        );
        expect(Number(newHelper[0].c)).toBe(1);
        if (round === 2) {
          const added = await executeQuery(
            `MATCH (n:Function) WHERE n.filePath = 'src/lib.ts' AND n.name = 'addedFnRound2' RETURN count(n) AS c`,
          );
          expect(Number(added[0].c)).toBe(1);
        }

        // Both unchanged importers still exist exactly once and CALL scoreOf.
        for (const fn of ['runScore', 'runSecond']) {
          const edgeCount = await executeQuery(
            `MATCH (a:Function)-[r:CodeRelation {type: 'CALLS'}]->(b:Function) WHERE a.name = '${fn}' AND b.name = 'scoreOf' RETURN count(r) AS c`,
          );
          expect(Number(edgeCount[0].c)).toBe(1);
        }
        if (round === 1) {
          // Identical function symbols -> node count invariant vs full rebuild baseline.
          expect(meta!.stats?.nodes ?? 0).toBeGreaterThanOrEqual(baseNodeCount - 1);
        }
      } finally {
        await closeLbug();
      }
    }
  }, 300_000);
});
