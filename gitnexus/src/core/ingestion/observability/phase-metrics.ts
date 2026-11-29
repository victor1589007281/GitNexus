/**
 * Phase-level structured metrics collector.
 *
 * Provides per-phase and per-sub-phase timing, throughput, memory, and error
 * tracking. Metrics are JSON-serializable and feed into `index-report.json`.
 *
 * Usage:
 *   const metrics = new PhaseMetricsCollector('scopeResolution');
 *   metrics.startSubPhase('extractParsedFile');
 *   // ... work ...
 *   metrics.endSubPhase(parsedFiles.length);
 *   const result = metrics.finalize();
 *   syncLog('metrics', JSON.stringify(result));
 */

export interface PhaseMetrics {
  phaseName: string;
  startTime: number;
  endTime?: number;
  durationMs?: number;
  /** Total items processed (files, sites, edges, etc.) */
  itemsProcessed: number;
  /** Calculated after finalize */
  itemsPerSecond?: number;
  /** Peak heap memory in MB */
  peakMemoryMB?: number;
  /** Sub-phase breakdown */
  subPhases: SubPhaseMetrics[];
  /** Errors encountered (recoverable or not) */
  errors: Array<{ time: number; message: string; recoverable: boolean }>;
}

export interface SubPhaseMetrics {
  name: string;
  startTime: number;
  endTime?: number;
  itemCount?: number;
  /** items / second */
  throughput?: number;
}

export class PhaseMetricsCollector {
  private metrics: PhaseMetrics;
  private currentSubPhase?: SubPhaseMetrics;
  private memoryCheckInterval?: NodeJS.Timeout;
  private peakMemory = 0;

  constructor(phaseName: string) {
    this.metrics = {
      phaseName,
      startTime: Date.now(),
      itemsProcessed: 0,
      subPhases: [],
      errors: [],
    };
    // Sample once up front so a phase shorter than the sampling interval still
    // reports the heap it started from instead of a hard-coded 0.
    this.sampleMemory();
    this.startMemoryMonitoring();
  }

  /** Begin a named sub-phase (e.g. 'extractParsedFile'). */
  startSubPhase(name: string): void {
    this.currentSubPhase = { name, startTime: Date.now() };
  }

  /** End the current sub-phase, optionally recording how many items were processed. */
  endSubPhase(itemCount?: number): void {
    if (!this.currentSubPhase) return;
    this.currentSubPhase.endTime = Date.now();
    const duration = this.currentSubPhase.endTime - this.currentSubPhase.startTime;
    this.currentSubPhase.itemCount = itemCount;
    this.currentSubPhase.throughput =
      itemCount && duration > 0 ? itemCount / (duration / 1000) : undefined;
    this.metrics.subPhases.push(this.currentSubPhase);
    this.currentSubPhase = undefined;
  }

  /** Record overall progress (total items processed so far). */
  recordProgress(processed: number, _total?: number): void {
    this.metrics.itemsProcessed = processed;
  }

  /** Record an error encountered during the phase. */
  recordError(message: string, recoverable: boolean): void {
    this.metrics.errors.push({ time: Date.now(), message, recoverable });
  }

  /** Finalize metrics, stop memory monitoring, and return the snapshot. */
  finalize(): PhaseMetrics {
    this.sampleMemory(); // capture the end-of-phase heap before stopping the timer
    this.metrics.endTime = Date.now();
    this.metrics.durationMs = this.metrics.endTime - this.metrics.startTime;
    if (this.metrics.durationMs > 0) {
      this.metrics.itemsPerSecond = this.metrics.itemsProcessed / (this.metrics.durationMs / 1000);
    }
    this.metrics.peakMemoryMB = Math.round(this.peakMemory / 1024 / 1024);
    if (this.memoryCheckInterval) {
      clearInterval(this.memoryCheckInterval);
      this.memoryCheckInterval = undefined;
    }
    return { ...this.metrics };
  }

  /** Get the current metrics without finalizing (useful for live dashboards). */
  snapshot(): PhaseMetrics {
    this.sampleMemory();
    return {
      ...this.metrics,
      endTime: Date.now(),
      durationMs: Date.now() - this.metrics.startTime,
      peakMemoryMB: Math.round(this.peakMemory / 1024 / 1024),
    };
  }

  private sampleMemory(): void {
    this.peakMemory = Math.max(this.peakMemory, process.memoryUsage().heapUsed);
  }

  private startMemoryMonitoring(): void {
    // Sample every 2 seconds — frequent enough to catch peaks, light enough
    // to avoid measurable overhead.
    this.memoryCheckInterval = setInterval(() => this.sampleMemory(), 2000);
  }
}
