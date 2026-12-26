import { describe, expect, it } from 'vitest';
import { promises as fs } from 'fs';
import os from 'os';
import path from 'path';
import {
  isRecoverableRunFailure,
  summarizeFailure,
  writeRunHealth,
} from '../../src/core/run-health.js';

describe('run-health persistence', () => {
  it('writes run-health.json atomically into an existing storage directory', async () => {
    const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'gitnexus-run-health-'));
    try {
      await writeRunHealth(dir, { ok: true, at: 123, mode: 'full' });
      const raw = await fs.readFile(path.join(dir, 'run-health.json'), 'utf8');
      expect(JSON.parse(raw)).toEqual({ ok: true, at: 123, mode: 'full' });
      expect((await fs.readdir(dir)).filter((name) => name.endsWith('.tmp'))).toEqual([]);
    } finally {
      await fs.rm(dir, { recursive: true, force: true });
    }
  });

  it('never creates a missing storage directory', async () => {
    const home = await fs.mkdtemp(path.join(os.tmpdir(), 'gitnexus-run-health-'));
    try {
      await writeRunHealth(path.join(home, 'repo', '.gitnexus'), { ok: false, at: 1, mode: 'full' });
      expect(await fs.readdir(home)).toEqual([]);
    } finally {
      await fs.rm(home, { recursive: true, force: true });
    }
  });

  it('classifies recoverable store failures and tolerates hostile thrown values', () => {
    expect(isRecoverableRunFailure(new Error('database disk image is corrupt'))).toBe(true);
    expect(isRecoverableRunFailure(new Error('--repair-fts cannot be used with --skip-fts'))).toBe(false);
    const throwing = {
      toString: () => {
        throw new Error('toString exploded');
      },
    };
    expect(() => summarizeFailure(throwing)).not.toThrow();
    expect(() => isRecoverableRunFailure(throwing)).not.toThrow();
    expect(() => summarizeFailure(Object.create(null))).not.toThrow();
  });
});
