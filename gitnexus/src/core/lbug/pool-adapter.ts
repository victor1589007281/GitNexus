/**
 * LadybugDB connection pool (core). Used by MCP, sync, search, wiki, etc.
 *
 * LadybugDB Adapter (Connection Pool)
 *
 * Manages a pool of LadybugDB databases keyed by repoId, each with
 * multiple Connection objects for safe concurrent query execution.
 *
 * LadybugDB Connections are NOT thread-safe — a single Connection
 * segfaults if concurrent .query() calls hit it simultaneously.
 * This adapter provides a checkout/return connection pool so each
 * concurrent query gets its own Connection from the same Database.
 *
 * @see https://docs.ladybugdb.com/concurrency — multiple Connections
 * from the same Database is the officially supported concurrency pattern.
 */

import fs from 'fs/promises';
import os from 'os';
import path from 'path';
import lbug from '@ladybugdb/core';
import { isReadOnlyDbError, loadFTSExtension } from './lbug-adapter.js';
import {
  createLbugDatabase,
  isWalCorruptionError,
  WAL_RECOVERY_SUGGESTION,
} from './lbug-config.js';
import { deepSanitizeParams } from './utf8.js';
import { isAnalyzeWriteLockHeld } from './write-lock.js';
import { onCoreDbClosed } from './db-lifecycle-events.js';
import {
  isMissingFsError,
  isMissingShadowSidecarError,
  isReadOnlyShadowReplayError,
  preflightLbugSidecars,
  quarantineUnusableWalCheckpointArchive,
  quarantineWalForMissingShadow,
  renameFailureMessage,
  statIfExists,
} from './sidecar-recovery.js';

/**
 * Probe whether a Windows FTS extension binary is locally installed under
 * ~/.lbdb/extension/<any-version>/win_amd64/fts/. Returns true on the first
 * version dir whose libfts.lbug_extension exists on disk; false if the
 * extension root is missing or contains no FTS binary.
 *
 * Gates the Windows skip-FTS-load guard below so we only skip the load
 * when no extension binary is present. When at least one binary exists,
 * loadFTSExtension is called with policy: 'load-only' — LadybugDB resolves
 * LOAD EXTENSION fts to its version-specific path internally, and the
 * ExtensionManager's tryLoad try/catch handles version-mismatch errors
 * cleanly without ever attempting dlopen of a stale binary. The install
 * path that the #1199/#1217 SIGSEGV documented is never exercised at
 * query time.
 *
 * Exported so unit tests can exercise the probe directly against a
 * temp-dir plus spied `os.homedir()` — see lbug-pool-win-fts-probe.test.ts.
 */
export async function hasLocalWinFtsExtension(): Promise<boolean> {
  try {
    const extRoot = path.join(os.homedir(), '.lbdb', 'extension');
    const versions = await fs.readdir(extRoot);
    for (const v of versions) {
      try {
        await fs.stat(path.join(extRoot, v, 'win_amd64', 'fts', 'libfts.lbug_extension'));
        return true;
      } catch {
        /* missing for this version, keep looking */
      }
    }
  } catch {
    /* no .lbdb/extension dir */
  }
  return false;
}

/** Per-repo pool: one Database, many Connections */
interface PoolEntry {
  db: lbug.Database;
  /** Available connections ready for checkout */
  available: lbug.Connection[];
  /** Number of connections currently checked out */
  checkedOut: number;
  /** Queued waiters for when all connections are busy */
  waiters: Array<(conn: lbug.Connection) => void>;
  lastUsed: number;
  dbPath: string;
  /** Set to true when the pool entry is closed — checkin will close orphaned connections */
  closed: boolean;
  /** Resolver fired once the last checked-out connection returns to a closed entry */
  onIdleClose?: () => void;
}

const pool = new Map<string, PoolEntry>();

/**
 * Listeners notified when a pool entry is torn down (LRU eviction, idle
 * timeout, explicit close). Used by upper layers (e.g. the BM25 search
 * module) to invalidate per-repo caches that must not outlive the pool
 * entry that produced them.
 *
 * Listeners run synchronously inside `closeOne` after the pool entry has
 * been removed; throwing listeners are isolated so one bad listener does
 * not prevent others from firing or break teardown.
 */
type PoolCloseListener = (repoId: string) => void;
const poolCloseListeners = new Set<PoolCloseListener>();

/**
 * Subscribe to pool-close events. Returns a disposer that removes the
 * listener (handy for tests).
 */
export function addPoolCloseListener(listener: PoolCloseListener): () => void {
  poolCloseListeners.add(listener);
  return () => {
    poolCloseListeners.delete(listener);
  };
}

/**
 * Shared Database cache keyed by resolved dbPath.
 * Multiple repoIds pointing to the same path share one native Database
 * object to avoid exhausting the buffer manager's mmap budget.
 */
interface SharedDB {
  db: lbug.Database;
  refCount: number;
  ftsLoaded: boolean;
  /** When true, closeOne skips db.close() — the Database is owned externally. */
  external?: boolean;
}
const dbCache = new Map<string, SharedDB>();

/** Max repos in the pool (LRU eviction) */
const MAX_POOL_SIZE = 5;
/** Idle timeout before closing a repo's connections */
const IDLE_TIMEOUT_MS = 5 * 60 * 1000; // 5 minutes
/** Max connections per repo (caps concurrent queries per repo) */
const MAX_CONNS_PER_REPO = 8;

let idleTimer: ReturnType<typeof setInterval> | null = null;

// Stdout-capture state lives in `gitnexus/src/mcp/stdio-capture.ts` — a leaf
// module with zero non-`node:` imports. We re-export the same symbols here
// so the existing test mock seam (`gitnexus/src/mcp/core/lbug-adapter.ts`
// re-exports * from this file, and 8+ test files use that path with
// `vi.mock(...)`) continues to work without churn. The source of truth is
// the leaf module; this re-export is a compatibility shim.
//
// Why the leaf module exists: Codex's adversarial review on PR #1383 found
// that putting this state in pool-adapter.ts pulled `@ladybugdb/core` into
// `cli/mcp.ts`'s static-import closure (via stdio-context → pool-adapter →
// @ladybugdb/core), corrupting stdout in the pre-sentinel window. Routing
// through the leaf breaks that chain.
export { realStdoutWrite, realStderrWrite, setActiveStdoutWrite } from '../../mcp/stdio-capture.js';
import { getActiveStdoutWrite, realStderrWrite } from '../../mcp/stdio-capture.js';

let stdoutSilenceCount = 0;
/** True while pre-warming connections — prevents watchdog from prematurely restoring stdout */
let preWarmActive = false;

/**
 * Start the idle cleanup timer (runs every 60s)
 */
function ensureIdleTimer(): void {
  if (idleTimer) return;
  idleTimer = setInterval(() => {
    const now = Date.now();
    for (const [repoId, entry] of pool) {
      if (now - entry.lastUsed > IDLE_TIMEOUT_MS && entry.checkedOut === 0) {
        closeOne(repoId);
      }
    }
  }, 60_000);
  if (idleTimer && typeof idleTimer === 'object' && 'unref' in idleTimer) {
    (idleTimer as NodeJS.Timeout).unref();
  }
}

/**
 * Touch a repo to reset its idle timeout.
 * Call this during long-running operations to prevent the connection from being closed.
 */
export const touchRepo = (repoId: string): void => {
  const entry = pool.get(repoId);
  if (entry) {
    entry.lastUsed = Date.now();
  }
};

/**
 * Evict the least-recently-used repo if pool is at capacity
 */
function evictLRU(): void {
  if (pool.size < MAX_POOL_SIZE) return;

  let oldestId: string | null = null;
  let oldestTime = Infinity;
  for (const [id, entry] of pool) {
    if (entry.checkedOut === 0 && entry.lastUsed < oldestTime) {
      oldestTime = entry.lastUsed;
      oldestId = id;
    }
  }
  if (oldestId) {
    closeOne(oldestId);
  }
}

/**
 * Async teardown tasks (closing native connections and Databases) tracked so
 * a subsequent `initLbug` / `initLbugWithDb` on the same `dbPath` can await
 * handle release before reopening. Without this, fire-and-forget `db.close()`
 * races `new Database(samePath)` and leaves two native databases on one file.
 */
const closingTasks = new Set<Promise<void>>();

function trackClosing(task: Promise<void>): void {
  closingTasks.add(task);
  void task.finally(() => {
    closingTasks.delete(task);
  });
}

async function awaitPendingCloses(): Promise<void> {
  while (closingTasks.size > 0) {
    await Promise.all([...closingTasks].map((p) => p.catch(() => {})));
  }
}

/**
 * Remove a repo from the pool, close its connections, and release its
 * shared Database ref.  Only closes the Database when no other repoIds
 * reference it (refCount === 0).
 *
 * Pool map removal and listener notification are synchronous (callers rely
 * on `isLbugReady(repoId)` flipping immediately). Native connection and
 * Database closes are awaited asynchronously via `closingTasks`, and the
 * shared Database is only closed after all borrowed connections have been
 * returned and closed — never while a query is still executing on it.
 */
function closeOne(repoId: string): void {
  const entry = pool.get(repoId);
  if (!entry) return;

  entry.closed = true;
  pool.delete(repoId);

  const availableConns = entry.available.splice(0, entry.available.length);
  const availClosePromises = availableConns.map((conn) => conn.close().catch(() => {}));

  const whenBorrowedDrained =
    entry.checkedOut === 0
      ? Promise.resolve()
      : new Promise<void>((resolve) => {
          entry.onIdleClose = resolve;
        });

  const task = (async () => {
    await Promise.all(availClosePromises);
    await whenBorrowedDrained;

    const shared = dbCache.get(entry.dbPath);
    if (shared && shared.db === entry.db) {
      shared.refCount--;
      if (shared.refCount <= 0) {
        // Remove from cache for BOTH pool-owned and external DBs: keeping an
        // external entry whose core Database was closed caused pool-adapter
        // to hand out connections on a closed native Database (segfault).
        dbCache.delete(entry.dbPath);
        if (!shared.external) {
          await shared.db.close().catch(() => {});
        }
      }
    }
  })();
  trackClosing(task);

  // Notify listeners AFTER the pool entry is gone so any cache-invalidation
  // they perform is consistent with `isLbugReady(repoId) === false`.
  for (const listener of poolCloseListeners) {
    try {
      listener(repoId);
    } catch {
      // Isolate listener failures — teardown must complete.
    }
  }
}

// If the core adapter (lbug-adapter.ts safeClose) closes a Database that the
// pool is sharing via initLbugWithDb, immediately tear down pool entries that
// reference it so no query ever runs against a closed Database.
onCoreDbClosed((closedDb) => {
  for (const [repoId, entry] of [...pool.entries()]) {
    if (entry.db === closedDb) {
      closeOne(repoId);
    }
  }
  for (const [dbPath, shared] of [...dbCache.entries()]) {
    if (shared.db === closedDb) {
      dbCache.delete(dbPath);
    }
  }
});

/**
 * Create a new Connection from a repo's Database.
 * Silences stdout to prevent native module output from corrupting MCP stdio.
 */
let activeQueryCount = 0;

/**
 * Silence stdout by replacing process.stdout.write with a no-op.
 * Uses a reference counter so nested silence/restore pairs are safe.
 * Exported so other modules (e.g. embedder) use the same mechanism instead
 * of independently patching stdout, which causes restore-order conflicts.
 */
export function silenceStdout(): void {
  if (stdoutSilenceCount++ === 0) {
    // eslint-disable-next-line no-restricted-syntax -- silencing infrastructure; replacement is a no-op
    process.stdout.write = (() => true) as any;
  }
}

export function restoreStdout(): void {
  if (--stdoutSilenceCount <= 0) {
    stdoutSilenceCount = 0;
    // eslint-disable-next-line no-restricted-syntax -- restoring the active stdout-write handler is the silencing API contract
    process.stdout.write = getActiveStdoutWrite();
  }
}

// Safety watchdog: restore stdout if it gets stuck silenced (e.g. native crash
// inside createConnection before restoreStdout runs).
// Exempts active queries and pre-warm — these legitimately hold silence for
// longer than 1 second (queries can take up to QUERY_TIMEOUT_MS = 30s).
setInterval(() => {
  if (stdoutSilenceCount > 0 && !preWarmActive && activeQueryCount === 0) {
    stdoutSilenceCount = 0;
    // eslint-disable-next-line no-restricted-syntax -- watchdog recovery for stuck silencing
    process.stdout.write = getActiveStdoutWrite();
  }
}, 1000).unref();

function createConnection(db: lbug.Database): lbug.Connection {
  silenceStdout();
  try {
    return new lbug.Connection(db);
  } finally {
    restoreStdout();
  }
}

/** Query timeout in milliseconds */
const QUERY_TIMEOUT_MS = 30_000;
/** Waiter queue timeout in milliseconds */
const WAITER_TIMEOUT_MS = 15_000;

const LOCK_RETRY_ATTEMPTS = 3;
const LOCK_RETRY_DELAY_MS = 2000;
const SHADOW_REPLAY_PROBE_QUERY = 'MATCH (n) RETURN n LIMIT 1';

const poolSidecarLogger = {
  warn: (message: string): void => {
    realStderrWrite(`${message}\n`);
  },
  debug: (_message: string): void => {},
  info: (message: string): void => {
    realStderrWrite(`${message}\n`);
  },
};

type TryQuarantineResult = { kind: 'quarantined'; path: string } | { kind: 'peer-handled' };

/**
 * Guard every sidecar-rename and writable-shadow-replay path in the pool:
 * a read-only pool reader must NEVER rename `.wal` / `.wal.checkpoint` or
 * open a writable Database to replay shadow pages while an `analyze` writer
 * (in another process, or this one) holds the exclusive analyze write lock.
 */
async function assertNoActiveAnalyzeWriter(dbPath: string, action: string): Promise<void> {
  if (await isAnalyzeWriteLockHeld(dbPath, { excludePid: process.pid })) {
    throw new Error(
      `GitNexus: refusing to ${action} for ${dbPath}: Could not set lock — another gitnexus ` +
        'analyze process holds the exclusive write lock on this index. Retry after it finishes.',
    );
  }
}

/**
 * Pool-local quarantine guard that tolerates the concurrent-peer race the
 * direct adapter does NOT face (the direct adapter holds `acquireInitLock`,
 * a cross-process file lock, around its quarantine calls — so any ENOENT
 * there is a real bug, not a benign race).
 *
 * On ENOENT from `fs.rename`, re-inspects via `statIfExists` to confirm the
 * WAL really is gone. If gone, returns `{ kind: 'peer-handled' }`. If the
 * WAL is somehow still present after the ENOENT (filesystem race we don't
 * fully model), re-throws as a classified error rather than silently
 * returning success — preserves the lock-invariant principle at the pool
 * sites too.
 *
 * On any non-ENOENT failure, classifies through `renameFailureMessage`:
 * EACCES/EPERM/EBUSY → permission-specific message; everything else
 * (including the LadybugDB missing-shadow error if it ever propagates here)
 * → `shadowSidecarRecoveryMessage`.
 *
 * See plan: docs/plans/2026-05-21-001-fix-pr-1747-quarantine-enoent-and-large-wal-plan.md (U2)
 */
async function tryQuarantineForMissingShadow(
  dbPath: string,
  opts: { reason: string },
): Promise<TryQuarantineResult> {
  await assertNoActiveAnalyzeWriter(dbPath, 'quarantine WAL for missing shadow');
  try {
    const quarantinePath = await quarantineWalForMissingShadow(dbPath, {
      logger: poolSidecarLogger,
      level: 'warn',
      reason: opts.reason,
    });
    return { kind: 'quarantined', path: quarantinePath };
  } catch (err) {
    if (isMissingFsError(err)) {
      const walStat = await statIfExists(`${dbPath}.wal`);
      if (walStat === null) {
        return { kind: 'peer-handled' };
      }
      // Defensive: ENOENT during rename but WAL still present afterwards.
      // Don't silently swallow — surface a classified error. ENOENT falls
      // through to shadowSidecarRecoveryMessage in renameFailureMessage.
      throw new Error(renameFailureMessage(dbPath, err));
    }
    // Classify the rename failure itself — EACCES/EPERM/EBUSY get the
    // permission-specific message; everything else falls through.
    throw new Error(renameFailureMessage(dbPath, err));
  }
}

async function probeDatabaseForShadowReplay(db: lbug.Database): Promise<void> {
  const conn = createConnection(db);
  try {
    const queryResult = await conn.query(SHADOW_REPLAY_PROBE_QUERY);
    const result = Array.isArray(queryResult) ? queryResult[0] : queryResult;
    await result.getAll();
    result.close?.();
  } finally {
    await conn.close().catch(() => {});
  }
}

async function replayShadowPagesWithWritableOpen(dbPath: string): Promise<void> {
  await assertNoActiveAnalyzeWriter(dbPath, 'replay shadow pages via writable open');
  let db: lbug.Database | undefined;
  try {
    db = createLbugDatabase(lbug, dbPath, { throwOnWalReplayFailure: false });
    await db.init();
    await probeDatabaseForShadowReplay(db);
  } catch (err) {
    if (isMissingShadowSidecarError(err)) {
      await tryQuarantineForMissingShadow(dbPath, {
        reason: 'pool writable replay recovery',
      });
      return;
    }
    throw err;
  } finally {
    if (db) await db.close().catch(() => {});
  }
}

async function openReadOnlyDatabase(dbPath: string): Promise<lbug.Database> {
  let db: lbug.Database | undefined;
  silenceStdout();
  try {
    await preflightLbugSidecars(dbPath, {
      mode: 'read-only',
      logger: poolSidecarLogger,
      // Never quarantine WAL sidecars from a pool open: preflight renames race
      // active writers. Reactive quarantine below is separately guarded by
      // assertNoActiveAnalyzeWriter and only runs when no analyze lock is held.
      allowQuarantine: false,
    });

    // ── Strict-first open ────────────────────────────────────────────────────
    // `throwOnWalReplayFailure: false` documents itself as "silently ignore the
    // failure and replay up to where the error occurred", but in
    // @ladybugdb/core 0.18.x a *checksum* rejection is not ignored: the native
    // code proceeds and SIGSEGVs, killing the whole MCP server with no JS-level
    // chance to recover (kubernetes index: a leftover `lbug.wal.checkpoint`
    // archive from an aborted checkpoint → every `gitnexus context` call exited
    // 139). Opening strictly first turns that into a catchable error.
    const openWith = async (throwOnWalReplayFailure: boolean): Promise<lbug.Database> => {
      const candidate = createLbugDatabase(lbug, dbPath, {
        readOnly: true,
        throwOnWalReplayFailure,
      });
      try {
        await candidate.init();
        return candidate;
      } catch (err) {
        await candidate.close().catch(() => {});
        throw err;
      }
    };

    try {
      db = await openWith(true);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      if (isWalCorruptionError(err)) {
        // A rejected archived WAL is the one sidecar the reactive `.wal`
        // quarantine in `doInitLbug` cannot clean up. Move it aside and retry
        // strictly; if there is no archive, rethrow so that existing reactive
        // path quarantines the live WAL instead.
        await assertNoActiveAnalyzeWriter(dbPath, 'quarantine archived WAL checkpoint');
        const moved = await quarantineUnusableWalCheckpointArchive(dbPath, {
          logger: poolSidecarLogger,
          reason: 'the engine rejected it with a WAL checksum error',
        });
        if (!moved) throw err;
        db = await openWith(true);
      } else if (
        isReadOnlyShadowReplayError(err) ||
        isMissingShadowSidecarError(err) ||
        /\bwal\b|replay/i.test(message)
      ) {
        // Replay-related but not a checksum rejection: keep the documented
        // lenient contract ("replay up to where the error occurred"). The probe
        // below then owns the read-only shadow-replay / missing-shadow cases.
        db = await openWith(false);
      } else {
        // Unrelated failure (lock, IO, ...): do not mask it behind a second
        // open attempt.
        throw err;
      }
    }
    try {
      await probeDatabaseForShadowReplay(db);
    } catch (err) {
      if (isMissingShadowSidecarError(err)) {
        await db.close().catch(() => {});
        db = undefined;
        await tryQuarantineForMissingShadow(dbPath, {
          reason: 'pool read-only recovery',
        });
        await preflightLbugSidecars(dbPath, {
          mode: 'read-only',
          logger: poolSidecarLogger,
          allowQuarantine: true,
        });
        db = createLbugDatabase(lbug, dbPath, {
          readOnly: true,
          throwOnWalReplayFailure: false,
        });
        await db.init();
        await probeDatabaseForShadowReplay(db);
        return db;
      }
      if (!isReadOnlyShadowReplayError(err)) {
        throw err;
      }
      await db.close().catch(() => {});
      db = undefined;
      await replayShadowPagesWithWritableOpen(dbPath);
      db = createLbugDatabase(lbug, dbPath, {
        readOnly: true,
        throwOnWalReplayFailure: false,
      });
      await db.init();
      await probeDatabaseForShadowReplay(db);
    }
    return db;
  } catch (err) {
    if (db) await db.close().catch(() => {});
    throw err;
  } finally {
    restoreStdout();
  }
}

/**
 * Quarantine the .wal file and retry opening the database.
 * Used when the initial open fails with a WAL corruption error.
 */
async function tryQuarantineAndReopen(dbPath: string, repoId: string): Promise<lbug.Database> {
  await assertNoActiveAnalyzeWriter(dbPath, 'quarantine WAL and reopen');
  const walPath = dbPath + '.wal';
  const quarantineName = `${walPath}.corrupt.${Date.now()}-${Math.random().toString(36).slice(2)}`;
  try {
    await fs.rename(walPath, quarantineName);
  } catch {
    throw new Error(
      `LadybugDB WAL corruption detected for ${repoId}. ` +
        `Run \`gitnexus analyze\` to rebuild the index. (quarantine failed)`,
    );
  }
  realStderrWrite(
    `GitNexus: LadybugDB WAL quarantined for ${repoId}; graph may be stale. ` +
      `Run \`gitnexus analyze\` to rebuild the index.\n`,
  );
  return await openReadOnlyDatabase(dbPath);
}

/** Deduplicates concurrent initLbug calls for the same repoId */
const initPromises = new Map<string, Promise<void>>();

/**
 * Initialize (or reuse) a Database + connection pool for a specific repo.
 * Retries on lock errors (e.g., when `gitnexus analyze` is running).
 *
 * Concurrent calls for the same repoId are deduplicated — the second caller
 * awaits the first's in-progress init rather than starting a redundant one.
 */
export const initLbug = async (repoId: string, dbPath: string): Promise<void> => {
  const existing = pool.get(repoId);
  if (existing) {
    existing.lastUsed = Date.now();
    return;
  }

  // Deduplicate concurrent init calls for the same repoId —
  // prevents double-init race when multiple parallel tool calls
  // trigger initialization for the same repo simultaneously.
  const pending = initPromises.get(repoId);
  if (pending) return pending;

  const promise = doInitLbug(repoId, dbPath);
  initPromises.set(repoId, promise);
  try {
    await promise;
  } finally {
    initPromises.delete(repoId);
  }
};

/**
 * Internal init — creates DB, pre-warms connections, loads FTS, then registers pool.
 * Pool entry is registered LAST so concurrent executeQuery calls see either
 * "not initialized" (and throw) or a fully ready pool — never a half-built one.
 */
async function doInitLbug(repoId: string, dbPath: string): Promise<void> {
  // Check if database exists
  try {
    await fs.stat(dbPath);
  } catch {
    throw new Error(`LadybugDB not found at ${dbPath}. Run: gitnexus analyze`);
  }

  evictLRU();
  await awaitPendingCloses();

  // Reuse an existing native Database if another repoId already opened this path.
  // This prevents buffer manager exhaustion from multiple mmap regions on the same file.
  let shared = dbCache.get(dbPath);
  if (!shared) {
    // Open in read-only mode — MCP server never writes to the database.
    // This allows multiple MCP server instances to read concurrently, and
    // avoids lock conflicts when `gitnexus analyze` is writing.
    let lastError: Error | null = null;
    for (let attempt = 1; attempt <= LOCK_RETRY_ATTEMPTS; attempt++) {
      try {
        const db = await openReadOnlyDatabase(dbPath);
        shared = { db, refCount: 0, ftsLoaded: false };
        dbCache.set(dbPath, shared);
        break;
      } catch (err: any) {
        lastError = err instanceof Error ? err : new Error(String(err));

        if (isWalCorruptionError(lastError)) {
          try {
            const db = await tryQuarantineAndReopen(dbPath, repoId);
            shared = { db, refCount: 0, ftsLoaded: false };
            dbCache.set(dbPath, shared);
            break;
          } catch (retryErr) {
            throw new Error(
              `LadybugDB WAL corruption detected for ${repoId}. ${WAL_RECOVERY_SUGGESTION} ` +
                `(${retryErr instanceof Error ? retryErr.message : String(retryErr)})`,
            );
          }
        }

        if (
          lastError.message.startsWith('LadybugDB checkpoint sidecar is missing') ||
          lastError.message.startsWith('GitNexus could not move the LadybugDB WAL sidecar') ||
          isMissingShadowSidecarError(lastError)
        ) {
          throw lastError;
        }

        const isLockError =
          lastError.message.includes('Could not set lock') ||
          /\block(\b|ed|ing)/i.test(lastError.message);
        if (!isLockError || attempt === LOCK_RETRY_ATTEMPTS) break;
        await new Promise((resolve) => setTimeout(resolve, LOCK_RETRY_DELAY_MS * attempt));
      }
    }

    if (!shared) {
      throw new Error(
        `LadybugDB unavailable for ${repoId}. Another process may be rebuilding the index. ` +
          `Retry later. (${lastError?.message || 'unknown error'})`,
      );
    }
  }

  shared.refCount++;
  const db = shared.db;

  // Pre-create the full pool upfront so createConnection() (which silences
  // stdout) is never called lazily during active query execution.
  // Mark preWarmActive so the watchdog timer doesn't interfere.
  preWarmActive = true;
  const available: lbug.Connection[] = [];
  try {
    for (let i = 0; i < MAX_CONNS_PER_REPO; i++) {
      available.push(createConnection(db));
    }
  } finally {
    preWarmActive = false;
  }

  // Load FTS extension once per shared Database.
  // Done BEFORE pool registration so no concurrent checkout can grab
  // the connection while the async FTS load is in progress.
  // policy: 'load-only' — the read pool must never trigger a network
  // install; analyze owns extension installation. If LOAD fails, search
  // features degrade gracefully and the user-facing query path proceeds.
  if (!shared.ftsLoaded) {
    // Windows guard: LOAD EXTENSION fts crashes with SIGSEGV on Windows during
    // *install* — the @ladybugdb/core out-of-process installer hits an unhandled
    // error path that signals SIGSEGV instead of throwing (see #1199, #1217).
    // The previous unconditional skip was over-broad: it also disabled FTS on
    // hosts where the binary was already on disk and only needed LOAD, leaving
    // BM25 silently degraded with no error path (see #1690).
    //
    // Probe ~/.lbdb/extension/*/win_amd64/fts/ first. If any binary is on disk
    // we run loadFTSExtension(..., 'load-only'); the install path is never
    // exercised, and LadybugDB's version-specific resolution + ExtensionManager
    // try/catch handle stale/zero-byte siblings cleanly (verified empirically
    // on Win10 + Node 22.19 + gitnexus 1.6.5 + @ladybugdb/core 0.16.1). With
    // no binary at all, we fall back to the upstream skip so install-time
    // SIGSEGV continues to be avoided.
    if (process.platform === 'win32') {
      shared.ftsLoaded = (await hasLocalWinFtsExtension())
        ? await loadFTSExtension(available[0], { policy: 'load-only' })
        : true;
    } else {
      shared.ftsLoaded = await loadFTSExtension(available[0], { policy: 'load-only' });
    }
  }

  // Register pool entry only after all connections are pre-warmed and FTS is
  // loaded.  Concurrent executeQuery calls see either "not initialized"
  // (and throw cleanly) or a fully ready pool — never a half-built one.
  pool.set(repoId, {
    db,
    available,
    checkedOut: 0,
    waiters: [],
    lastUsed: Date.now(),
    dbPath,
    closed: false,
  });
  ensureIdleTimer();
}

/**
 * Initialize a pool entry from a pre-existing Database object.
 *
 * Used in tests to avoid the writable→close→read-only cycle that crashes
 * on macOS due to N-API destructor segfaults.  The pool adapter reuses
 * the core adapter's writable Database instead of opening a new read-only one.
 *
 * The Database is registered in the shared dbCache so closeOne() decrements
 * the refCount correctly.  If the Database is already cached (e.g. another
 * repoId already injected it), the existing entry is reused.
 */
export async function initLbugWithDb(
  repoId: string,
  existingDb: lbug.Database,
  dbPath: string,
): Promise<void> {
  const existing = pool.get(repoId);
  if (existing && existing.db === existingDb) {
    existing.lastUsed = Date.now();
    return;
  }
  if (existing) {
    closeOne(repoId);
  }
  await awaitPendingCloses();

  // Register in dbCache with external: true so other initLbug() calls
  // for the same dbPath reuse this Database instead of trying to open
  // a new one (which would fail with a file lock error).
  // closeOne() respects the external flag and skips db.close().
  let shared = dbCache.get(dbPath);
  if (!shared || (shared.db !== existingDb && shared.refCount <= 0)) {
    shared = { db: existingDb, refCount: 0, ftsLoaded: false, external: true };
    dbCache.set(dbPath, shared);
  }
  shared.refCount++;

  const available: lbug.Connection[] = [];
  preWarmActive = true;
  try {
    for (let i = 0; i < MAX_CONNS_PER_REPO; i++) {
      available.push(createConnection(existingDb));
    }
  } finally {
    preWarmActive = false;
  }

  // Load FTS extension if not already loaded on this Database.
  // policy: 'load-only' — same contract as initLbug above; the read pool
  // must not block on a network install during query execution.
  // Windows guard: same probe-then-load policy as doInitLbug above.
  if (!shared.ftsLoaded) {
    if (process.platform === 'win32') {
      shared.ftsLoaded = (await hasLocalWinFtsExtension())
        ? await loadFTSExtension(available[0], { policy: 'load-only' })
        : true;
    } else {
      shared.ftsLoaded = await loadFTSExtension(available[0], { policy: 'load-only' });
    }
  }

  pool.set(repoId, {
    db: existingDb,
    available,
    checkedOut: 0,
    waiters: [],
    lastUsed: Date.now(),
    dbPath,
    closed: false,
  });
  ensureIdleTimer();
}

/**
 * Checkout a connection from the pool.
 * Returns an available connection, or creates a new one if under the cap.
 * If all connections are busy and at cap, queues the caller until one is returned.
 */
function checkout(entry: PoolEntry): Promise<lbug.Connection> {
  if (entry.closed) {
    return Promise.reject(new Error('Connection pool entry is closed'));
  }
  // Fast path: grab an available connection
  if (entry.available.length > 0) {
    entry.checkedOut++;
    return Promise.resolve(entry.available.pop()!);
  }

  // If retired timed-out connections temporarily reduced the live pool size
  // below the pre-warm cap, create a replacement rather than failing with an
  // integrity error or handing out a still-busy native Connection.
  const totalConns = entry.available.length + entry.checkedOut;
  if (totalConns < MAX_CONNS_PER_REPO) {
    try {
      const fresh = createConnection(entry.db);
      entry.checkedOut++;
      return Promise.resolve(fresh);
    } catch (err) {
      return Promise.reject(err);
    }
  }

  // At capacity — queue the caller with a timeout.
  return new Promise<lbug.Connection>((resolve, reject) => {
    const waiter = (conn: lbug.Connection) => {
      clearTimeout(timer);
      resolve(conn);
    };
    const timer = setTimeout(() => {
      const idx = entry.waiters.indexOf(waiter);
      if (idx !== -1) entry.waiters.splice(idx, 1);
      reject(
        new Error(
          `Connection pool exhausted: timed out after ${WAITER_TIMEOUT_MS}ms waiting for a free connection`,
        ),
      );
    }, WAITER_TIMEOUT_MS);
    entry.waiters.push(waiter);
  });
}

/**
 * Return a connection to the pool after use.
 * If the pool entry was closed while the connection was checked out (e.g.
 * LRU eviction), close the orphaned connection instead of returning it.
 * If there are queued waiters, hand the connection directly to the next one
 * instead of putting it back in the available array (avoids race conditions).
 */
function checkin(entry: PoolEntry, conn: lbug.Connection): void {
  if (entry.closed) {
    // Pool entry was deleted during checkout — close the orphaned connection
    // before the Database itself is closed. Keep `checkedOut` elevated until
    // native `conn.close()` completes so `whenBorrowedDrained` (and therefore
    // `shared.db.close()`) cannot run while a connection handle is still closing.
    trackClosing(
      conn
        .close()
        .catch(() => {})
        .then(() => {
          entry.checkedOut = Math.max(0, entry.checkedOut - 1);
          if (entry.checkedOut === 0 && entry.onIdleClose) {
            const resolveIdle = entry.onIdleClose;
            entry.onIdleClose = undefined;
            resolveIdle();
          }
        }),
    );
    return;
  }
  if (entry.waiters.length > 0) {
    // Hand directly to the next waiter — no intermediate available state
    const waiter = entry.waiters.shift()!;
    waiter(conn);
  } else {
    entry.checkedOut = Math.max(0, entry.checkedOut - 1);
    entry.available.push(conn);
  }
}

/**
 * Retire a connection whose native work did not finish before our timeout.
 * A timed-out native query is STILL executing on its Connection; returning
 * that Connection to `available` lets the next query run concurrently on the
 * same non-thread-safe handle → `double free` / heap corruption.
 */
function retireConnection(
  entry: PoolEntry,
  conn: lbug.Connection,
  underlyingWork: Promise<unknown>,
): void {
  // Keep `checkedOut` elevated until the in-flight native query has settled and
  // `conn.close()` has completed — both for `checkout` capacity accounting and
  // so `closeOne` never closes `shared.db` underneath a live query/connection.
  trackClosing(
    underlyingWork
      .catch(() => {})
      .then(() => conn.close())
      .catch(() => {})
      .then(() => {
        entry.checkedOut = Math.max(0, entry.checkedOut - 1);
        if (entry.closed) {
          if (entry.checkedOut === 0 && entry.onIdleClose) {
            const resolveIdle = entry.onIdleClose;
            entry.onIdleClose = undefined;
            resolveIdle();
          }
          return;
        }
        // Replenish an idle connection if capacity was lost, waking waiters.
        if (entry.waiters.length > 0) {
          try {
            const fresh = createConnection(entry.db);
            entry.checkedOut++;
            const waiter = entry.waiters.shift()!;
            waiter(fresh);
          } catch {
            /* best-effort replenishment */
          }
        }
      }),
  );
}

/**
 * Execute a query on a specific repo's connection pool.
 * Automatically checks out a connection, runs the query, and returns it.
 */
/** Race a promise against a timeout */
function withTimeout<T>(promise: Promise<T>, ms: number, label: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout>;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${label} timed out after ${ms}ms`)), ms);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

export const executeQuery = async (repoId: string, cypher: string): Promise<any[]> => {
  return await executeParameterized(repoId, cypher, {});
};

/**
 * Execute a parameterized query on a specific repo's connection pool.
 * Uses prepare/execute pattern to prevent Cypher injection.
 */
export const executeParameterized = async (
  repoId: string,
  cypher: string,
  params: Record<string, any>,
): Promise<any[]> => {
  const entry = pool.get(repoId);
  if (!entry) {
    throw new Error(`LadybugDB not initialized for repo "${repoId}". Call initLbug first.`);
  }

  entry.lastUsed = Date.now();

  const conn = await checkout(entry);
  silenceStdout();
  activeQueryCount++;
  let finished = false;
  let retired = false;
  const safeParams = deepSanitizeParams(params ?? {});
  try {
    const runWork = (async (): Promise<any[]> => {
      const stmt = await conn.prepare(cypher);
      if (!stmt.isSuccess()) {
        const errMsg = await stmt.getErrorMessage();
        throw new Error(`Prepare failed: ${errMsg}`);
      }
      const queryResult = await conn.execute(stmt, safeParams);
      const results = Array.isArray(queryResult) ? queryResult : [queryResult];
      let rows: any[] = [];
      try {
        rows = await results[0].getAll();
      } finally {
        for (const r of results) {
          try {
            await r.close?.();
          } catch {
            /* already closed */
          }
        }
      }
      return rows;
    })();
    void runWork.catch(() => {}); // observed below (and by timeout branch)
    const trackedWork = runWork.finally(() => {
      finished = true;
    });
    try {
      return await withTimeout(trackedWork, QUERY_TIMEOUT_MS, 'Query');
    } catch (err) {
      if (!finished) {
        retired = true;
        retireConnection(entry, conn, trackedWork);
      }
      throw err;
    }
  } catch (err) {
    if (isReadOnlyDbError(err)) {
      throw new Error('Write operations are not allowed. The pool adapter is read-only.');
    }
    throw err;
  } finally {
    activeQueryCount--;
    restoreStdout();
    if (!retired) checkin(entry, conn);
  }
};

/**
 * Close one or all repo pools.
 * If repoId is provided, close only that repo's connections.
 * If omitted, close all repos.
 * Resolves only after native connections and owned Databases have closed,
 * so callers can immediately reopen the same path safely.
 */
export const closeLbug = async (repoId?: string): Promise<void> => {
  if (repoId) {
    closeOne(repoId);
    await awaitPendingCloses();
    return;
  }

  for (const id of [...pool.keys()]) {
    closeOne(id);
  }

  if (idleTimer) {
    clearInterval(idleTimer);
    idleTimer = null;
  }
  await awaitPendingCloses();
};

/**
 * Check if a specific repo's pool is active
 */
export const isLbugReady = (repoId: string): boolean => pool.has(repoId);
