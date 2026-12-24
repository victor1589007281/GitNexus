/**
 * Cross-process exclusive write lock for LadybugDB analyze runs.
 *
 * LadybugDB's own `.lock` / file handle locking is advisory and per-open; a
 * second `Database` handle in the SAME process is NOT excluded (verified on
 * @ladybugdb/core 0.18.2), and full-rebuild `fs.rm` of `lbug`/`lbug.wal` is
 * completely unguarded. Two concurrent `gitnexus analyze` processes on the
 * same `.gitnexus/lbug` therefore interleave CSV COPY, WAL pages and FTS DDL,
 * producing rows with another generation's bytes cut mid-character (invalid
 * UTF-8), duplicate IDs, and native `double free` aborts.
 *
 * Protocol:
 * - Atomic `O_CREAT | O_EXCL` file `<dbPath>.analyze.lock` holding JSON
 *   `{ pid, hostname, startedAt, token }`.
 * - Queues while a live local (same hostname) PID owns the lock — regardless
 *   of lock age (large repos legitimately analyze for tens of minutes).
 * - Reclaims ONLY locks whose local owner PID is dead, via atomic rename to a
 *   unique quarantine path + token verification before unlink (never unlinks
 *   a successor's fresh lock).
 * - Foreign-host locks are never reclaimed automatically (PID spaces differ).
 * - Default timeout 10 minutes, configurable with `GITNEXUS_WRITE_LOCK_TIMEOUT_MS`
 *   or `options.timeoutMs`; timeout throws a friendly, actionable error.
 * - Release is idempotent, verifies the token before unlinking, and is also
 *   wired to process `exit` (SIGKILL leaves the file behind, which is safe
 *   because dead-PID reclamation handles it on the next acquire).
 */

import fs from 'fs/promises';
import fsSyncModule, { constants as fsConstants } from 'fs';
import os from 'os';
import path from 'path';
import crypto from 'crypto';

export interface AnalyzeWriteLockInfo {
  pid: number;
  hostname: string;
  startedAt: number;
  token: string;
}

export interface AcquireWriteLockOptions {
  timeoutMs?: number;
  pollIntervalMs?: number;
  /** Called (at most once per ~2s) when the caller is queued behind a live writer. */
  onWait?: (owner: AnalyzeWriteLockInfo | null, waitedMs: number) => void;
}

export interface AnalyzeWriteLockHandle {
  path: string;
  info: AnalyzeWriteLockInfo;
  release: () => Promise<void>;
}

export const DEFAULT_WRITE_LOCK_TIMEOUT_MS = 10 * 60 * 1000;
export const WRITE_LOCK_TIMEOUT_ENV = 'GITNEXUS_WRITE_LOCK_TIMEOUT_MS';
/** Unparseable lock files (e.g. writer crashed mid-write) are reclaimed after this grace period. */
const UNPARSEABLE_LOCK_GRACE_MS = 30_000;

export const analyzeWriteLockPath = (dbPath: string): string => `${dbPath}.analyze.lock`;
/** Alias matching the task's naming convention (`<lbug>.analyze.lock`). */
export const writeLockPathFor = analyzeWriteLockPath;
export const _writeLockPathForTest = analyzeWriteLockPath;

export const isPidAlive = (pid: number): boolean => {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    const code = (err as NodeJS.ErrnoException)?.code;
    if (code === 'EPERM') return true;
    return false;
  }
};

const isMissing = (err: unknown): boolean =>
  (err as NodeJS.ErrnoException | undefined)?.code === 'ENOENT';

export const resolveWriteLockTimeoutMs = (override?: number): number => {
  if (typeof override === 'number' && Number.isFinite(override) && override >= 0) {
    return override;
  }
  const raw = process.env[WRITE_LOCK_TIMEOUT_ENV];
  if (raw !== undefined && raw !== '') {
    const parsed = Number(raw);
    if (Number.isFinite(parsed) && parsed >= 0) return parsed;
  }
  return DEFAULT_WRITE_LOCK_TIMEOUT_MS;
};

const readLockInfo = async (lockPath: string): Promise<AnalyzeWriteLockInfo | null> => {
  if (typeof fs.readFile !== 'function') return null;
  const raw = await fs.readFile(lockPath, 'utf8');
  try {
    const parsed = JSON.parse(raw) as Partial<AnalyzeWriteLockInfo>;
    if (
      typeof parsed?.pid === 'number' &&
      typeof parsed.hostname === 'string' &&
      typeof parsed.token === 'string'
    ) {
      return {
        pid: parsed.pid,
        hostname: parsed.hostname,
        startedAt: typeof parsed.startedAt === 'number' ? parsed.startedAt : 0,
        token: parsed.token,
      };
    }
  } catch {
    /* partial/corrupt JSON — handled by caller */
  }
  return null;
};

/**
 * Atomically claim a stale lock file by renaming it aside, verifying the token
 * still matches what we observed, and restoring with exclusive create if we
 * accidentally grabbed a successor's lock.
 */
const reclaimLockFile = async (
  lockPath: string,
  expectedToken: string | null,
): Promise<boolean> => {
  const claimPath = `${lockPath}.reclaim.${process.pid}.${crypto.randomBytes(6).toString('hex')}`;
  try {
    await fs.rename(lockPath, claimPath);
  } catch (err) {
    if (isMissing(err)) return true; // someone else already removed it — caller retries immediately
    return false;
  }
  try {
    let observedToken: string | null = null;
    try {
      const info = await readLockInfo(claimPath);
      observedToken = info?.token ?? null;
    } catch {
      /* unreadable after rename */
    }
    const matches =
      expectedToken !== null ? observedToken === expectedToken : observedToken === null; // we only reclaim unparseable locks after grace period
    if (!matches) {
      // We grabbed a different lock than the one we inspected — put it back
      // without overwriting any lock a new writer may have created meanwhile.
      try {
        await fs.copyFile(claimPath, lockPath, fsConstants.COPYFILE_EXCL);
      } catch {
        /* a new lock already exists at lockPath */
      }
      return false;
    }
    try {
      await fs.unlink(claimPath);
    } catch {
      /* best-effort */
    }
    return true;
  } catch {
    return false;
  }
};

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/**
 * In-process FIFO chain per lock file. Without this, two concurrent callers in
 * the SAME process would both see `owner.pid === process.pid` alive and poll
 * each other until timeout (self-deadlock). Queuing in-process first means the
 * second caller simply waits for the first one's handle to release.
 */
const localTails = new Map<string, Promise<void>>();

export async function acquireAnalyzeWriteLockHandle(
  dbPath: string,
  options: AcquireWriteLockOptions = {},
): Promise<AnalyzeWriteLockHandle> {
  const lockPath = analyzeWriteLockPath(dbPath);
  const localKey = path.resolve(lockPath);
  const previousLocal = localTails.get(localKey) ?? Promise.resolve();
  let releaseLocalTurn!: () => void;
  const myTurn = new Promise<void>((resolve) => {
    releaseLocalTurn = resolve;
  });
  const tail = previousLocal.then(() => myTurn);
  localTails.set(localKey, tail);
  await previousLocal;

  try {
    return await acquireFileLockHandle(lockPath, options, () => {
      releaseLocalTurn();
      if (localTails.get(localKey) === tail) localTails.delete(localKey);
    });
  } catch (err) {
    releaseLocalTurn();
    if (localTails.get(localKey) === tail) localTails.delete(localKey);
    throw err;
  }
}

const acquireFileLockHandle = async (
  lockPath: string,
  options: AcquireWriteLockOptions,
  onReleased: () => void,
): Promise<AnalyzeWriteLockHandle> => {
  const timeoutMs = resolveWriteLockTimeoutMs(options.timeoutMs);
  const pollMs = Math.max(25, options.pollIntervalMs ?? 200);
  const info: AnalyzeWriteLockInfo = {
    pid: process.pid,
    hostname: os.hostname(),
    startedAt: Date.now(),
    token: crypto.randomBytes(16).toString('hex'),
  };
  const payload = JSON.stringify(info);

  if (typeof fs.mkdir === 'function') {
    await fs.mkdir(path.dirname(lockPath), { recursive: true });
  }

  const start = Date.now();
  let lastWaitNotify = 0;
  let notifiedInitialWait = false;

  while (true) {
    try {
      const handle = await fs.open(
        lockPath,
        fsConstants.O_CREAT | fsConstants.O_EXCL | fsConstants.O_WRONLY,
        0o600,
      );
      try {
        await handle.writeFile(payload);
      } finally {
        await handle.close();
      }

      let released = false;
      const release = async (): Promise<void> => {
        if (released) return;
        released = true;
        process.removeListener('exit', onExitCleanup);
        try {
          const current = await readLockInfo(lockPath);
          if (current && current.token === info.token) {
            await fs.unlink(lockPath);
          }
        } catch (err) {
          if (isMissing(err)) return;
          // If lock file became unreadable, leave it for dead-PID reclamation.
        } finally {
          onReleased();
        }
      };
      const onExitCleanup = (): void => {
        if (released) return;
        released = true;
        try {
          const raw = fsSyncModule.readFileSync(lockPath, 'utf8');
          const parsed = JSON.parse(raw) as { token?: string };
          if (parsed?.token === info.token) fsSyncModule.unlinkSync(lockPath);
        } catch {
          /* best-effort at exit */
        }
      };
      process.once('exit', onExitCleanup);

      return { path: lockPath, info, release };
    } catch (err) {
      if ((err as NodeJS.ErrnoException)?.code !== 'EEXIST') {
        throw err;
      }
    }

    // Lock file exists — inspect the owner.
    const elapsed = Date.now() - start;
    if (elapsed >= timeoutMs) {
      let ownerDesc = 'unknown owner';
      try {
        const owner = await readLockInfo(lockPath);
        if (owner) {
          ownerDesc =
            `pid ${owner.pid} on host ${owner.hostname}` +
            (owner.startedAt ? `, started ${new Date(owner.startedAt).toISOString()}` : '');
        }
      } catch {
        /* fall through to generic message */
      }
      throw new Error(
        `GitNexus: timed out after ${timeoutMs}ms waiting for exclusive write lock on ${lockPath} ` +
          `(held by ${ownerDesc}). Another gitnexus analyze process is writing this index. ` +
          `Wait for it to finish, or set ${WRITE_LOCK_TIMEOUT_ENV} to a larger timeout (ms) if it is ` +
          `legitimately still running. If that PID is a leftover from a crashed container host, ` +
          `remove the stale lock file after confirming no writer is active.`,
      );
    }

    try {
      const owner = await readLockInfo(lockPath);
      if (owner) {
        if (owner.hostname !== os.hostname()) {
          // Foreign host on a shared filesystem: never reclaim by local PID.
          if (!notifiedInitialWait || elapsed - lastWaitNotify >= 30_000) {
            notifiedInitialWait = true;
            lastWaitNotify = elapsed;
            options.onWait?.(owner, elapsed);
          }
          await sleep(Math.min(pollMs, Math.max(10, timeoutMs - elapsed)));
          continue;
        }
        if (isPidAlive(owner.pid)) {
          if (!notifiedInitialWait || elapsed - lastWaitNotify >= 30_000) {
            notifiedInitialWait = true;
            lastWaitNotify = elapsed;
            options.onWait?.(owner, elapsed);
          }
          await sleep(Math.min(pollMs, Math.max(10, timeoutMs - elapsed)));
          continue;
        }
        // Local owner PID is dead (SIGKILL / crash). Reclaim safely.
        await reclaimLockFile(lockPath, owner.token);
        continue;
      }
      // Unparseable lock file (possibly mid-write). Give the creator a grace period.
      if (typeof fs.stat === 'function') {
        try {
          const st = await fs.stat(lockPath);
          if (Date.now() - st.mtimeMs > UNPARSEABLE_LOCK_GRACE_MS) {
            await reclaimLockFile(lockPath, null);
            continue;
          }
        } catch {
          /* disappeared — retry immediately */
          continue;
        }
      }
    } catch {
      // Lock disappeared between EEXIST and read — retry immediately.
      continue;
    }

    await sleep(Math.min(pollMs, Math.max(10, timeoutMs - elapsed)));
  }
};

/** Acquire the exclusive analyze write lock; returns an idempotent release function. */
export const acquireAnalyzeWriteLock = async (
  dbPath: string,
  options: AcquireWriteLockOptions = {},
): Promise<() => Promise<void>> => {
  const handle = await acquireAnalyzeWriteLockHandle(dbPath, options);
  return handle.release;
};

export const withAnalyzeWriteLock = async <T>(
  dbPath: string,
  fn: () => Promise<T>,
  options: AcquireWriteLockOptions = {},
): Promise<T> => {
  const release = await acquireAnalyzeWriteLock(dbPath, options);
  try {
    return await fn();
  } finally {
    await release();
  }
};

/**
 * Inspect the current lock holder if it is a live local writer.
 * Returns null when there is no lock, the owner is dead, or fs mocks lack readFile.
 */
export const getLiveAnalyzeWriteLockInfo = async (
  dbPath: string,
): Promise<AnalyzeWriteLockInfo | null> => {
  try {
    const info = await readLockInfo(analyzeWriteLockPath(dbPath));
    if (!info) return null;
    if (info.hostname !== os.hostname()) return info; // assume foreign-host writer is live
    return isPidAlive(info.pid) ? info : null;
  } catch {
    return null;
  }
};

/** True when a live writer (other than `excludePid`, if given) holds the write lock. */
export const isAnalyzeWriteLockHeld = async (
  dbPath: string,
  options: { excludePid?: number } = {},
): Promise<boolean> => {
  const info = await getLiveAnalyzeWriteLockInfo(dbPath);
  if (!info) return false;
  if (options.excludePid !== undefined && info.pid === options.excludePid) return false;
  return true;
};
