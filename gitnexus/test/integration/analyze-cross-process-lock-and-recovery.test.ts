/**
 * Real cross-process write-lock and crash self-healing integration tests.
 *
 * Spawns real Node child processes importing the built `dist/` modules (so
 * two independent OS processes contend for the same `.gitnexus/lbug` index),
 * SIGKILLs a lock holder to simulate an uncatchable crash, runs sequential
 * incremental analyze runs (inc1 → inc2 → inc3), and verifies plain
 * `runFullAnalysis` (no `--force`) auto-recovers dirty markers.
 *
 * All repos and indexes live in fresh OS temp dirs — NEVER `/mnt/data`.
 */
import fs from 'fs/promises';
import { copyFile, mkdir } from 'fs/promises';
import { execSync, spawn, type ChildProcess } from 'child_process';
import path from 'path';
import { fileURLToPath, pathToFileURL } from 'url';
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createTempDir } from '../helpers/test-db.js';
import {
  getStoragePaths,
  loadMeta,
  saveMeta,
  type RepoMeta,
} from '../../src/storage/repo-manager.js';
import { runFullAnalysis } from '../../src/core/run-analyze.js';
import { initLbug, closeLbug, executeQuery } from '../../src/core/lbug/lbug-adapter.js';
import { verifySearchFTSIndexes } from '../../src/core/search/fts-indexes.js';
import { analyzeWriteLockPath } from '../../src/core/lbug/write-lock.js';
import { WRITE_LOCK_TIMEOUT_ENV } from '../../src/core/lbug/write-lock.js';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(HERE, '..', '..');
const DIST = path.join(REPO_ROOT, 'dist');
const FIXTURE_SRC = path.resolve(HERE, '..', 'fixtures', 'mini-repo', 'src');
const CB = { onProgress: () => {} };

const distUrl = (rel: string): string => pathToFileURL(path.join(DIST, rel)).href;

interface ChildHandle {
  child: ChildProcess;
  out: () => string;
  err: () => string;
  exited: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
}

const spawnNode = (
  code: string,
  args: string[] = [],
  env: Record<string, string> = {},
): ChildHandle => {
  const child = spawn(process.execPath, ['--input-type=module', '-e', code, ...args], {
    env: { ...process.env, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stdout = '';
  let stderr = '';
  child.stdout!.on('data', (d) => {
    stdout += d.toString('utf8');
  });
  child.stderr!.on('data', (d) => {
    stderr += d.toString('utf8');
  });
  const exited = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve) => {
    child.once('close', (code, signal) => resolve({ code, signal }));
  });
  return { child, out: () => stdout, err: () => stderr, exited };
};

const waitForOutput = async (h: ChildHandle, marker: string, timeoutMs: number): Promise<void> => {
  let exitInfo: { code: number | null; signal: NodeJS.Signals | null } | null = null;
  void h.exited.then((v) => {
    exitInfo = v;
  });
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (h.out().includes(marker)) return;
    if (exitInfo) {
      throw new Error(
        `Child exited early (${JSON.stringify(exitInfo)}) waiting for ${marker}:\nOUT:\n${h.out()}\nERR:\n${h.err()}`,
      );
    }
    await new Promise((r) => setTimeout(r, 25));
  }
  throw new Error(
    `Timed out waiting for "${marker}" in child output:\nOUT:\n${h.out()}\nERR:\n${h.err()}`,
  );
};

async function setupMiniRepo() {
  const tmp = await createTempDir('gitnexus-xproc-');
  const dest = path.join(tmp.dbPath, 'src');
  await mkdir(dest, { recursive: true });
  const names = [
    'index.ts',
    'handler.ts',
    'validator.ts',
    'formatter.ts',
    'middleware.ts',
    'logger.ts',
    'db.ts',
  ];
  for (const n of names) {
    await copyFile(path.join(FIXTURE_SRC, n), path.join(dest, n));
  }
  execSync('git init', { cwd: tmp.dbPath, stdio: 'pipe' });
  execSync('git -c user.name=test -c user.email=t@t -c commit.gpgsign=false add -A', {
    cwd: tmp.dbPath,
    stdio: 'pipe',
  });
  execSync('git -c user.name=test -c user.email=t@t -c commit.gpgsign=false commit -q -m initial', {
    cwd: tmp.dbPath,
    stdio: 'pipe',
  });
  return tmp;
}

const gitCommitAll = (repoPath: string, msg: string) => {
  execSync('git -c user.name=test -c user.email=t@t -c commit.gpgsign=false add -A', {
    cwd: repoPath,
    stdio: 'pipe',
  });
  execSync(
    `git -c user.name=test -c user.email=t@t -c commit.gpgsign=false commit -q -m "${msg}"`,
    {
      cwd: repoPath,
      stdio: 'pipe',
    },
  );
};

const assertRunHealthMode = async (storagePath: string, expectedMode: string) => {
  const health = JSON.parse(await fs.readFile(path.join(storagePath, 'run-health.json'), 'utf8'));
  expect(health.ok).toBe(true);
  expect(health.mode).toBe(expectedMode);
};

const assertFtsHealthyAndQueryable = async (lbugPath: string, expectToken?: string) => {
  await initLbug(lbugPath);
  try {
    expect(await verifySearchFTSIndexes(executeQuery)).toEqual([]);
    if (expectToken) {
      const rows = await executeQuery(
        `CALL QUERY_FTS_INDEX('Function', 'function_fts', '${expectToken}', conjunctive := false) RETURN node.id AS id LIMIT 10`,
      );
      expect(rows.length).toBeGreaterThanOrEqual(1);
    }
  } finally {
    await closeLbug();
  }
};

describe('cross-process analyze write lock and crash self-healing', () => {
  let repo: { dbPath: string; cleanup: () => Promise<void> } | null = null;
  let lbugPath = '';
  let storagePath = '';

  beforeAll(async () => {
    // Ensure built dist modules exist for child processes (built in test pipeline).
    await fs.access(path.join(DIST, 'core', 'lbug', 'write-lock.js'));
    await fs.access(path.join(DIST, 'core', 'run-analyze.js'));
    repo = await setupMiniRepo();
    ({ lbugPath, storagePath } = getStoragePaths(repo.dbPath));
    await runFullAnalysis(repo.dbPath, { skipAgentsMd: true }, CB);
  }, 180_000);

  afterAll(async () => {
    await closeLbug().catch(() => {});
    if (repo) await repo.cleanup();
  }, 120_000);

  it('two real OS processes never write concurrently: B queues behind A, controlled timeout on short timeoutMs', async () => {
    // Process A: holds analyze lock + writable LadybugDB handle and writes rows for ~2.2s.
    const scriptA = `
      import { acquireAnalyzeWriteLock } from ${JSON.stringify(distUrl('core/lbug/write-lock.js'))};
      import { initLbug, executePrepared, closeLbug } from ${JSON.stringify(distUrl('core/lbug/lbug-adapter.js'))};
      const lbugPath = process.argv[1];
      const release = await acquireAnalyzeWriteLock(lbugPath);
      await initLbug(lbugPath);
      process.stdout.write('A-HOLDING\\n');
      const start = Date.now();
      let i = 0;
      try {
        while (Date.now() - start < 2200) {
          await executePrepared('CREATE (:File {id: $id, name: $name})', {
            id: 'writerA-' + process.pid + '-' + (i++),
            name: 'writerA',
          });
          await new Promise((r) => setTimeout(r, 80));
        }
      } finally {
        await closeLbug();
        await release();
      }
      process.stdout.write('A-DONE writes=' + i + '\\n');
      process.exit(0);
    `;
    const a = spawnNode(scriptA, [lbugPath]);
    await waitForOutput(a, 'A-HOLDING', 30_000);

    // Child C1: contending write lock with GITNEXUS_WRITE_LOCK_TIMEOUT_MS=500 must fail cleanly.
    const scriptTimeout = `
      import { acquireAnalyzeWriteLock } from ${JSON.stringify(distUrl('core/lbug/write-lock.js'))};
      try {
        const release = await acquireAnalyzeWriteLock(process.argv[1], { pollIntervalMs: 50 });
        await release();
        process.stdout.write('UNEXPECTED-ACQUIRED\\n');
        process.exit(1);
      } catch (e) {
        process.stdout.write('TIMEOUT-MSG: ' + e.message + '\\n');
        process.exit(3);
      }
    `;
    const c1 = spawnNode(scriptTimeout, [lbugPath], { [WRITE_LOCK_TIMEOUT_ENV]: '500' });

    // Child C2: direct writable initLbug (bypassing runFullAnalysis) must refuse while A holds lock.
    const scriptDirectOpen = `
      import { initLbug, closeLbug } from ${JSON.stringify(distUrl('core/lbug/lbug-adapter.js'))};
      try {
        await initLbug(process.argv[1]);
        await closeLbug();
        process.stdout.write('UNEXPECTED-OPENED\\n');
        process.exit(1);
      } catch (e) {
        process.stdout.write('REFUSED-MSG: ' + e.message + '\\n');
        process.exit(4);
      }
    `;
    const c2 = spawnNode(scriptDirectOpen, [lbugPath]);

    // Process B: real full runFullAnalysis on the SAME repo — must queue on lock and succeed after A releases.
    const scriptB = `
      import { runFullAnalysis } from ${JSON.stringify(distUrl('core/run-analyze.js'))};
      const res = await runFullAnalysis(process.argv[1], { skipAgentsMd: true }, {
        onProgress: () => {},
        onLog: (m) => process.stdout.write('B-LOG: ' + m + '\\n'),
      });
      process.stdout.write('B-DONE upToDate=' + String(!!res.alreadyUpToDate) + '\\n');
      process.exit(0);
    `;
    const b = spawnNode(scriptB, [repo!.dbPath], { [WRITE_LOCK_TIMEOUT_ENV]: '60000' });

    const [ra, rb, rc1, rc2] = await Promise.all([a.exited, b.exited, c1.exited, c2.exited]);

    expect(ra.code, `A stderr: ${a.err()}`).toBe(0);
    expect(a.out()).toMatch(/A-DONE writes=\d+/);
    expect(Number(a.out().match(/A-DONE writes=(\d+)/)![1])).toBeGreaterThan(5);

    expect(rc1.code, `C1 out: ${c1.out()}`).toBe(3);
    expect(c1.out()).toContain('TIMEOUT-MSG:');
    expect(c1.out()).toMatch(/exclusive write lock/);
    expect(c1.out()).toContain(WRITE_LOCK_TIMEOUT_ENV);

    expect(rc2.code, `C2 out: ${c2.out()} err: ${c2.err()}`).toBe(4);
    expect(c2.out()).toContain('REFUSED-MSG:');
    expect(c2.out().toLowerCase()).toContain('lock');

    expect(rb.code, `B stderr: ${b.err()}\nB out: ${b.out()}`).toBe(0);
    expect(b.out()).toContain('B-DONE');
    expect(b.out()).toContain('Another gitnexus analyze process is writing this index');
    await expect(fs.access(analyzeWriteLockPath(lbugPath))).rejects.toThrow();

    // On-disk DB is intact and FTS-queryable after cross-process contention.
    await assertFtsHealthyAndQueryable(lbugPath);
  }, 180_000);

  it('SIGKILLed lock holder leaves lock file behind; plain analyze reclaims dead PID lock and succeeds', async () => {
    const scriptD = `
      import { acquireAnalyzeWriteLock } from ${JSON.stringify(distUrl('core/lbug/write-lock.js'))};
      await acquireAnalyzeWriteLock(process.argv[1]);
      process.stdout.write('D-HOLDING pid=' + process.pid + '\\n');
      setInterval(() => {}, 1000);
    `;
    const d = spawnNode(scriptD, [lbugPath]);
    await waitForOutput(d, 'D-HOLDING', 30_000);
    d.child.kill('SIGKILL');
    const rd = await d.exited;
    expect(rd.signal).toBe('SIGKILL');

    // SIGKILL bypasses JS exit hooks → lock file must still exist with the dead PID.
    const lockPath = analyzeWriteLockPath(lbugPath);
    const staleInfo = JSON.parse(await fs.readFile(lockPath, 'utf8'));
    expect(staleInfo.pid).toBe(d.child.pid);

    const prevTimeout = process.env[WRITE_LOCK_TIMEOUT_ENV];
    process.env[WRITE_LOCK_TIMEOUT_ENV] = '15000';
    try {
      await runFullAnalysis(repo!.dbPath, { skipAgentsMd: true }, CB);
    } finally {
      if (prevTimeout === undefined) delete process.env[WRITE_LOCK_TIMEOUT_ENV];
      else process.env[WRITE_LOCK_TIMEOUT_ENV] = prevTimeout;
    }
    await expect(fs.access(lockPath)).rejects.toThrow();
    await assertFtsHealthyAndQueryable(lbugPath);
  }, 180_000);

  it('sequential incremental runs inc1 → inc2 → inc3 succeed, keep IDs unique and FTS queryable', async () => {
    // inc1: modify existing file (add a new named function) and commit
    const loggerFile = path.join(repo!.dbPath, 'src', 'logger.ts');
    await fs.appendFile(
      loggerFile,
      '\nexport function incOneTokenAlpha(): string { return "alpha"; }\n',
      'utf8',
    );
    gitCommitAll(repo!.dbPath, 'inc1');
    const r1 = await runFullAnalysis(repo!.dbPath, { skipAgentsMd: true }, CB);
    expect(r1.alreadyUpToDate).toBeFalsy();
    await assertRunHealthMode(storagePath, 'incremental');
    expect((await loadMeta(storagePath))!.incrementalInProgress).toBeUndefined();
    await assertFtsHealthyAndQueryable(lbugPath, 'incOneTokenAlpha');

    // inc2: add a new file and commit
    await fs.writeFile(
      path.join(repo!.dbPath, 'src', 'brandNewIncTwo.ts'),
      'export function incTwoTokenBeta(): number { return 2; }\n',
      'utf8',
    );
    gitCommitAll(repo!.dbPath, 'inc2');
    const r2 = await runFullAnalysis(repo!.dbPath, { skipAgentsMd: true }, CB);
    expect(r2.alreadyUpToDate).toBeFalsy();
    await assertRunHealthMode(storagePath, 'incremental');
    await assertFtsHealthyAndQueryable(lbugPath, 'incTwoTokenBeta');

    // inc3: modify another file and commit
    const validatorFile = path.join(repo!.dbPath, 'src', 'validator.ts');
    await fs.appendFile(
      validatorFile,
      '\nexport function incThreeTokenGamma(): number { return 3; }\n',
      'utf8',
    );
    gitCommitAll(repo!.dbPath, 'inc3');
    const r3 = await runFullAnalysis(repo!.dbPath, { skipAgentsMd: true }, CB);
    expect(r3.alreadyUpToDate).toBeFalsy();
    await assertRunHealthMode(storagePath, 'incremental');

    await initLbug(lbugPath);
    try {
      expect(await verifySearchFTSIndexes(executeQuery)).toEqual([]);
      const fnIds = (await executeQuery(`MATCH (n:Function) RETURN n.id AS id`)).map((r) =>
        String(r.id),
      );
      expect(new Set(fnIds).size).toBe(fnIds.length);
      const hits = await executeQuery(
        `CALL QUERY_FTS_INDEX('Function', 'function_fts', 'incThreeTokenGamma', conjunctive := false) RETURN node.id AS id`,
      );
      expect(hits.length).toBeGreaterThanOrEqual(1);
    } finally {
      await closeLbug();
    }

    const meta = (await loadMeta(storagePath))!;
    expect(meta.incrementalInProgress).toBeUndefined();
    expect(meta.fullRebuildInProgress).toBeUndefined();
  }, 300_000);

  it('plain analyze with incrementalInProgress=true auto full-rebuilds (no --force), clears flags, cleans orphan CSVs', async () => {
    const meta = (await loadMeta(storagePath))!;
    const dirtyMeta: RepoMeta = {
      ...meta,
      incrementalInProgress: { startedAt: Date.now() - 120_000, toWriteCount: 7 },
    };
    await saveMeta(storagePath, dirtyMeta);
    const staleCsv = path.join(storagePath, 'csv-stale-orphan');
    await fs.mkdir(staleCsv, { recursive: true });
    await fs.writeFile(path.join(staleCsv, 'Function.csv'), 'leftover', 'utf8');

    const logs: string[] = [];
    const res = await runFullAnalysis(
      repo!.dbPath,
      { skipAgentsMd: true },
      { onProgress: () => {}, onLog: (m) => logs.push(m) },
    );
    expect(res.alreadyUpToDate).toBeFalsy();
    expect(logs.some((l) => l.includes('incrementalInProgress'))).toBe(true);
    await assertRunHealthMode(storagePath, 'full');

    const after = (await loadMeta(storagePath))!;
    expect(after.incrementalInProgress).toBeUndefined();
    expect(after.fullRebuildInProgress).toBeUndefined();
    await expect(fs.access(staleCsv)).rejects.toThrow();
    await assertFtsHealthyAndQueryable(lbugPath, 'incOneTokenAlpha');
  }, 180_000);

  it('plain analyze recovers fullRebuildInProgress crash window (lbug wiped), and --force wipes half-built files', async () => {
    // Crash window 1: meta saved fullRebuildInProgress BEFORE wiping lbug, then process killed
    // right after wiping lbug — plain `gitnexus analyze` (no --force) must self-heal.
    const meta = (await loadMeta(storagePath))!;
    await saveMeta(storagePath, {
      ...meta,
      fullRebuildInProgress: { startedAt: Date.now() - 60_000 },
    });
    await fs.rm(lbugPath, { force: true });

    await runFullAnalysis(repo!.dbPath, { skipAgentsMd: true }, CB);
    const after1 = (await loadMeta(storagePath))!;
    expect(after1.fullRebuildInProgress).toBeUndefined();
    expect(after1.incrementalInProgress).toBeUndefined();
    await assertFtsHealthyAndQueryable(lbugPath, 'incOneTokenAlpha');

    // Crash window 2: half-built garbage DB files + --force → wiped before open and rebuilt clean.
    await fs.writeFile(lbugPath, 'half-built-corrupt-store-bytes', 'utf8');
    await fs.writeFile(`${lbugPath}.wal`, 'garbage-wal', 'utf8');
    await fs.writeFile(`${lbugPath}.shadow`, 'garbage-shadow', 'utf8');
    await runFullAnalysis(repo!.dbPath, { skipAgentsMd: true, force: true }, CB);
    await assertFtsHealthyAndQueryable(lbugPath, 'incTwoTokenBeta');
    const after2 = (await loadMeta(storagePath))!;
    expect(after2.incrementalInProgress).toBeUndefined();
    expect(after2.fullRebuildInProgress).toBeUndefined();
  }, 300_000);
});
