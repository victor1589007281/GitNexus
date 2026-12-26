/**
 * Persist the outcome of the latest analyze run into `.gitnexus/run-health.json`.
 *
 * Consumers (webapp CodeIntel status) read this file to flag an index whose
 * last analyze failed after its last successful build and to offer a batch
 * `--force` repair. Best-effort only — a write failure must never fail analyze.
 */
import { promises as fs } from 'fs';
import path from 'path';

export interface RunHealthRecord {
  ok: boolean;
  at: number;
  mode: 'incremental' | 'full' | 'repair-fts';
  commit?: string | null;
  error?: string;
  recoverable?: boolean;
  forceRecommended?: boolean;
}

/** Failure signatures that a clean `--force` rebuild is expected to fix. */
const RECOVERABLE_FAILURE_PATTERN =
  /invalid utf-?8|FTS index .* (?:is inconsistent|cannot be built|hit invalid)|drop and recreate the FTS index|store is damaged|store is corrupt|\bWAL\b|checkpoint|corrupt|duplicated primary key|violates the uniqueness constraint/i;

function describeFailure(error: unknown): string {
  try {
    if (error instanceof Error) {
      const message = typeof error.message === 'string' ? error.message : '';
      return message || (typeof error.name === 'string' && error.name ? error.name : 'Error');
    }
    return String(error);
  } catch {
    try {
      return Object.prototype.toString.call(error);
    } catch {
      return typeof error === 'string' ? error : 'Unknown error';
    }
  }
}

export function isRecoverableRunFailure(error: unknown): boolean {
  return RECOVERABLE_FAILURE_PATTERN.test(describeFailure(error));
}

export function summarizeFailure(error: unknown): string {
  const detail = describeFailure(error);
  return detail.length > 1600 ? `${detail.slice(0, 1600)}…` : detail;
}

export async function writeRunHealth(storagePath: string, record: RunHealthRecord): Promise<void> {
  try {
    // Never create the storage directory here: validation failures must leave
    // the filesystem untouched, and they can run before any index exists.
    const file = path.join(storagePath, 'run-health.json');
    const tmp = `${file}.${process.pid}.${Date.now()}.tmp`;
    await fs.writeFile(tmp, JSON.stringify(record, null, 2) + '\n', 'utf8');
    await fs.rename(tmp, file);
  } catch {
    /* best-effort observability; never fail analyze because of it */
  }
}
