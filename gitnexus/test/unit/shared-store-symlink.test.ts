import { execFileSync } from 'node:child_process';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';
import { resolveSharedStore } from '../../src/storage/shared-store.js';

const roots: string[] = [];

async function makeLinkedRepo(): Promise<{ repo: string; linked: string }> {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), 'gitnexus-shared-symlink-'));
  roots.push(root);
  const repo = path.join(root, 'repo');
  const linked = path.join(root, 'repo-worktree');
  await fs.mkdir(repo);
  const git = (...args: string[]) =>
    execFileSync('git', args, { cwd: repo, encoding: 'utf8', stdio: 'pipe' }).trim();
  git('init', '-q');
  git('config', 'user.email', 'test@example.com');
  git('config', 'user.name', 'Test');
  await fs.writeFile(path.join(repo, 'README.md'), 'fixture\n');
  git('add', 'README.md');
  git('commit', '-qm', 'init');
  git('worktree', 'add', '-q', linked, '-b', 'linked-branch');
  return { repo, linked };
}

afterEach(async () => {
  for (const root of roots.splice(0)) {
    await fs.rm(root, { recursive: true, force: true });
  }
});

describe('shared store adoption with symlinked .gitnexus', () => {
  it('keeps using the symlinked external index instead of the shared store', async () => {
    const { repo, linked } = await makeLinkedRepo();
    const external = path.join(path.dirname(repo), 'external-index');
    await fs.mkdir(external);
    await fs.symlink(external, path.join(repo, '.gitnexus'), 'dir');

    expect(resolveSharedStore(repo)).toBeNull();
    // The sibling checkout without a managed symlink still resolves the store.
    expect(resolveSharedStore(linked)).not.toBeNull();
  });
});
