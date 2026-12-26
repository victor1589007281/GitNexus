/**
 * Synchronous phase logger — bypasses the event loop for immediate disk writes.
 *
 * Standard loggers (pino, console) schedule output through the event loop,
 * which means they produce **zero output** while a synchronous loop hogs the
 * CPU. This logger uses `fs.writeSync` so entries hit disk immediately,
 * even inside long-running synchronous computation.
 *
 * Use case:
 *   - scopeResolution 的 79 分钟同步解析期间，外部监控脚本可通过
 *     `tail -f .gitnexus/sync-phase.log` 实时观察进度
 *   - 心跳记录（PhaseHealthMonitor）在事件循环阻塞时仍然可达
 *   - 崩溃后通过日志回溯最后执行的子阶段
 *
 * Overhead: ~0.1 ms per write on SSD — negligible vs. multi-second sub-phases.
 */
import fs from 'node:fs';
import path from 'node:path';

let syncLogFd: number | null = null;
let syncLogPath: string | null = null;

/**
 * Initialize the synchronous logger.
 *
 * @param logDir  Directory for the log file. Created if missing.
 */
export function initSyncLogger(logDir: string): void {
  if (syncLogFd !== null) return; // Already initialized
  fs.mkdirSync(logDir, { recursive: true });
  syncLogPath = path.join(logDir, 'sync-phase.log');
  syncLogFd = fs.openSync(syncLogPath, 'a');
}

/**
 * Write a synchronous log entry.
 *
 * Safe to call from inside synchronous loops. If the logger has not been
 * initialized, the call is silently dropped (no throw, no event-loop delay).
 */
export function syncLog(phase: string, message: string, extra?: Record<string, unknown>): void {
  if (syncLogFd === null) return;
  const entry =
    JSON.stringify({
      time: new Date().toISOString(),
      phase,
      message,
      ...extra,
    }) + '\n';
  try {
    fs.writeSync(syncLogFd, entry);
  } catch {
    // Best-effort: if the fd is bad, drop the entry rather than crash the phase.
  }
}

/**
 * Flush and close the synchronous logger.
 *
 * Idempotent — safe to call multiple times.
 */
export function closeSyncLogger(): void {
  if (syncLogFd !== null) {
    try {
      fs.closeSync(syncLogFd);
    } catch {
      /* ignore */
    }
    syncLogFd = null;
  }
}

/**
 * Return the path to the current sync log file, or `null` if not initialized.
 */
export function getSyncLogPath(): string | null {
  return syncLogPath;
}

/** Whether the synchronous logger currently holds an open file descriptor. */
export function isSyncLoggerInitialized(): boolean {
  return syncLogFd !== null;
}

/**
 * Ensure any buffered sync-log data is flushed to disk.
 *
 * On POSIX `fs.writeSync` is already synchronous; on Windows this triggers
 * an explicit `fs.fsyncSync` for crash safety.
 */
export function flushSyncLogger(): void {
  if (syncLogFd === null) return;
  try {
    fs.fsyncSync(syncLogFd);
  } catch {
    /* ignore */
  }
}
