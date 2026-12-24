/**
 * Cross-process write lock unit tests (`<dbPath>.analyze.lock` protocol).
 * Uses real lock files in temp directories (never `/mnt/data`).
 */
import fs from 'fs/promises';
import os from 'os';
import path from 'path';
import { execFileSync } from 'child_process';
import { describe, it, expect } from 'vitest';
import {
  acquireAnalyzeWriteLock,
  acquireAnalyzeWriteLockHandle,
  analyzeWriteLockPath,
  isAnalyzeWriteLockHeld,
  getLiveAnalyzeWriteLockInfo,
  WRITE_LOCK_TIMEOUT_ENV,
} from '../../src/core/lbug/write-lock.js';
import { createTempDir } from '../helpers/test-db.js';

const writeLockJson = (lockPath: string, data: Record<string, unknown>) =>
  fs.writeFile(lockPath, JSON.stringify(data), 'utf8');

describe('analyze write lock', () => {
  it('creates lock file with pid/hostname/startedAt/token and removes it on idempotent release', async () => {
    const tmp = await createTempDir('gitnexus-lock-unit-');
    try {
      const dbPath = path.join(tmp.dbPath, 'lbug');
      const handle = await acquireAnalyzeWriteLockHandle(dbPath);
      expect(handle.path).toBe(analyzeWriteLockPath(dbPath));

      const raw = JSON.parse(await fs.readFile(handle.path, 'utf8'));
      expect(raw.pid).toBe(process.pid);
      expect(raw.hostname).toBe(os.hostname());
      expect(typeof raw.token).toBe('string');
      expect(typeof raw.startedAt).toBe('number');
      expect(await isAnalyzeWriteLockHeld(dbPath)).toBe(true);
      expect(await isAnalyzeWriteLockHeld(dbPath, { excludePid: process.pid })).toBe(false);
      await handle.release();
      await handle.release(); // idempotent
      await expect(fs.access(handle.path)).rejects.toThrow();
    } finally {
      await tmp.cleanup();
    }
  });

  it('excludePid filters out our own PID', async () => {
    const tmp = await createTempDir('gitnexus-lock-unit-');
    try {
      const dbPath = path.join(tmp.dbPath, 'lbug');
      const release = await acquireAnalyzeWriteLock(dbPath);
      expect(await isAnalyzeWriteLockHeld(dbPath)).toBe(true);
      expect(await isAnalyzeWriteLockHeld(dbPath, { excludePid: process.pid })).toBe(false);
      expect((await getLiveAnalyzeWriteLockInfo(dbPath))?.pid).toBe(process.pid);
      await release();
      expect(await isAnalyzeWriteLockHeld(dbPath)).toBe(false);
    } finally {
      await tmp.cleanup();
    }
  });

  it('queues behind a live holder and throws a clear timeout with GITNEXUS_WRITE_LOCK_TIMEOUT_MS hint on expiry', async () => {
    const tmp = await createTempDir('gitnexus-lock-unit-');
    const prevEnv = process.env[WRITE_LOCK_TIMEOUT_ENV];
    try {
      const dbPath = path.join(tmp.dbPath, 'lbug');
      // Simulate a live other-process writer holding the lock file (our own
      // live PID, distinct token, written directly so we test the cross-process
      // polling loop rather than the in-process FIFO).
      const lockPath = analyzeWriteLockPath(dbPath);
      await writeLockJson(lockPath, {
        pid: process.pid,
        hostname: os.hostname(),
        startedAt: Date.now(),
        token: 'someone-else-token',
      });
      process.env[WRITE_LOCK_TIMEOUT_ENV] = '250';
      try {
        await expect(acquireAnalyzeWriteLock(dbPath, { pollIntervalMs: 50 })).rejects.toThrow(
          /exclusive write lock/,
        );
        await expect(
          acquireAnalyzeWriteLock(dbPath, { timeoutMs: 250, pollIntervalMs: 50 }),
        ).rejects.toThrow(WRITE_LOCK_TIMEOUT_ENV);
      } finally {
        if (prevEnv === undefined) delete process.env[WRITE_LOCK_TIMEOUT_ENV];
        else process.env[WRITE_LOCK_TIMEOUT_ENV] = prevEnv;
      }
      await fs.unlink(lockPath);
    } finally {
      await tmp.cleanup();
    }
  });

  it('release verifies token and never deletes a successor lock it does not own', async () => {
    const tmp = await createTempDir('gitnexus-lock-unit-');
    try {
      const dbPath = path.join(tmp.dbPath, 'lbug');
      const handle = await acquireAnalyzeWriteLockHandle(dbPath);
      // Simulate external replacement of the lock file (new token)
      await writeLockJson(handle.path, {
        pid: process.pid,
        hostname: os.hostname(),
        startedAt: Date.now(),
        token: 'replacement-token',
      });
      await handle.release();
      const stillThere = JSON.parse(await fs.readFile(handle.path, 'utf8'));
      expect(stillThere.token).toBe('replacement-token');
      await fs.unlink(handle.path);
    } finally {
      await tmp.cleanup();
    }
  });

  it('reclaims a stale lock owned by a dead local PID', async () => {
    const tmp = await createTempDir('gitnexus-lock-unit-');
    try {
      const dbPath = path.join(tmp.dbPath, 'lbug');
      // Spawn a real child process that prints its PID and exits → guaranteed dead PID
      const out = execFileSync(
        process.execPath,
        ['-e', 'process.stdout.write(String(process.pid))'],
        {
          encoding: 'utf8',
        },
      );
      const deadPid = Number(out);
      expect(deadPid).toBeGreaterThan(0);
      expect(deadPid).not.toBe(process.pid);

      const lockPath = analyzeWriteLockPath(dbPath);
      await writeLockJson(lockPath, {
        pid: deadPid,
        hostname: os.hostname(),
        startedAt: Date.now() - 1000,
        token: 'dead-owner-token',
      });

      const start = Date.now();
      const release = await acquireAnalyzeWriteLock(dbPath, { timeoutMs: 5000 });
      expect(Date.now() - start).toBeLessThan(3000);
      const mine = JSON.parse(await fs.readFile(lockPath, 'utf8'));
      expect(mine.pid).toBe(process.pid);
      expect(mine.token).not.toBe('dead-owner-token');
      await release();
    } finally {
      await tmp.cleanup();
    }
  });

  it('never reclaims a foreign-host lock automatically', async () => {
    const tmp = await createTempDir('gitnexus-lock-unit-');
    try {
      const dbPath = path.join(tmp.dbPath, 'lbug');
      const lockPath = analyzeWriteLockPath(dbPath);
      await writeLockJson(lockPath, {
        pid: 999999,
        hostname: `${os.hostname()}-other-host-${process.pid}`,
        startedAt: Date.now() - 3600_000,
        token: 'foreign-token',
      });

      await expect(
        acquireAnalyzeWriteLock(dbPath, { timeoutMs: 250, pollIntervalMs: 50 }),
      ).rejects.toThrow(/exclusive write lock/);
      // Foreign lock untouched
      expect((await fs.stat(lockPath)).isFile()).toBe(true);
      await fs.unlink(lockPath);
    } finally {
      await tmp.cleanup();
    }
  });

  it('serializes concurrent same-process callers via in-process FIFO (no self-deadlock)', async () => {
    const tmp = await createTempDir('gitnexus-lock-unit-');
    try {
      const dbPath = path.join(tmp.dbPath, 'lbug');
      const events: string[] = [];
      const first = (async () => {
        const h = await acquireAnalyzeWriteLockHandle(dbPath, { timeoutMs: 2000 });
        events.push('A-enter');
        await new Promise((r) => setTimeout(r, 120));
        events.push('A-leave');
        await h.release();
      })();
      const second = (async () => {
        const h = await acquireAnalyzeWriteLockHandle(dbPath, { timeoutMs: 2000 });
        events.push('B-enter');
        events.push('B-leave');
        await h.release();
      })();
      await Promise.all([first, second]);
      expect(events).toEqual(['A-enter', 'A-leave', 'B-enter', 'B-leave']);
    } finally {
      await tmp.cleanup();
    }
  });
});
