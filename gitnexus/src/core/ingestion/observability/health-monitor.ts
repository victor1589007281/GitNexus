/**
 * Phase health monitor — heartbeat + timeout detection for long-running stages.
 *
 * Distinguishes "slow but healthy" from "dead/stuck" by requiring the phase
 * to call `heartbeat()` periodically. If no heartbeat arrives within the
 * configured timeout, an error is thrown (or a callback is invoked).
 *
 * External monitoring scripts can also tail `.gitnexus/sync-phase.log` and
 * check the `heartbeat` entries.
 *
 * Usage:
 *   const monitor = new PhaseHealthMonitor('scopeResolution', 120_000);
 *   monitor.heartbeat(); // call every few seconds inside the work loop
 *   // ... long work ...
 *   monitor.dispose();   // clean up timers
 */

import { syncLog } from '../utils/sync-logger.js';

export type HealthTimeoutHandler = (
  phaseName: string,
  elapsedMs: number,
  timeoutMs: number,
) => void;

export class PhaseHealthMonitor {
  private lastHeartbeat = Date.now();
  private timeoutTimer?: NodeJS.Timeout;
  private heartbeatTimer?: NodeJS.Timeout;
  private phaseName: string;
  private timeoutMs: number;
  private onTimeout?: HealthTimeoutHandler;
  private disposed = false;

  /**
   * @param phaseName   Human-readable phase name (used in logs / errors)
   * @param timeoutMs   Max milliseconds between heartbeats (default 60s)
   * @param onTimeout   Optional callback instead of throwing
   */
  constructor(phaseName: string, timeoutMs: number = 60_000, onTimeout?: HealthTimeoutHandler) {
    this.phaseName = phaseName;
    this.timeoutMs = timeoutMs;
    this.onTimeout = onTimeout;

    // Heartbeat every 5 seconds so the log file stays fresh for external scripts
    this.heartbeatTimer = setInterval(() => this.heartbeat(), 5000);

    // Check timeout every timeoutMs/2 — guarantees we detect a miss within
    // at most 1.5× timeoutMs.
    this.timeoutTimer = setInterval(
      () => {
        const elapsed = Date.now() - this.lastHeartbeat;
        if (elapsed > this.timeoutMs) {
          const err = new Error(
            `Phase '${phaseName}' health check failed — ${elapsed}ms without heartbeat (threshold ${timeoutMs}ms)`,
          );
          err.name = 'PhaseHealthTimeout';
          if (this.onTimeout) {
            this.onTimeout(phaseName, elapsed, this.timeoutMs);
          } else {
            throw err;
          }
        }
      },
      Math.max(timeoutMs / 2, 5000),
    );
  }

  /** Call this periodically from the phase's main loop. */
  heartbeat(): void {
    if (this.disposed) return;
    this.lastHeartbeat = Date.now();
    syncLog('heartbeat', `Phase '${this.phaseName}' alive`, {
      phase: this.phaseName,
      time: this.lastHeartbeat,
      pid: process.pid,
    });
  }

  /** Stop all timers. Idempotent. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }
    if (this.timeoutTimer) {
      clearInterval(this.timeoutTimer);
      this.timeoutTimer = undefined;
    }
  }
}
