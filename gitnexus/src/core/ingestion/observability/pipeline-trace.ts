/**
 * Pipeline tracer — distributed-tracing-style spans for the ingestion pipeline.
 *
 * Each index run is a single Trace. Each pipeline phase is a Span.
 * Sub-phases can be nested Spans. The export format is JSON Lines,
 * parseable by Jaeger / Zipkin / custom dashboards.
 *
 * Usage:
 *   const tracer = new PipelineTracer('index-' + repoName);
 *   const pipelineSpan = tracer.startSpan('pipeline');
 *   const crossFileSpan = tracer.startSpan('crossFile', pipelineSpan);
 *   tracer.log(crossFileSpan, 'Worker pool initialized');
 *   tracer.addTag(crossFileSpan, 'edgeCount', 42_000_000);
 *   tracer.endSpan(crossFileSpan);
 *   tracer.endSpan(pipelineSpan);
 *   fs.writeFileSync('.gitnexus/trace.jsonl', tracer.exportJsonl());
 */

export interface TraceSpan {
  traceId: string;
  spanId: string;
  parentSpanId?: string;
  name: string;
  startTime: number;
  endTime?: number;
  durationMs?: number;
  tags: Record<string, string | number>;
  logs: Array<{ time: number; message: string }>;
}

export class PipelineTracer {
  private spans: TraceSpan[] = [];
  private activeSpans = new Map<string, TraceSpan>();
  private traceId: string;

  constructor(traceId: string) {
    this.traceId = traceId;
  }

  /** Start a new span. Returns the spanId. */
  startSpan(name: string, parentSpanId?: string): string {
    const spanId = this.generateId();
    const span: TraceSpan = {
      traceId: this.traceId,
      spanId,
      parentSpanId,
      name,
      startTime: Date.now(),
      tags: {},
      logs: [],
    };
    this.spans.push(span);
    this.activeSpans.set(spanId, span);
    return spanId;
  }

  /** End a span, computing its duration. */
  endSpan(spanId: string): void {
    const span = this.activeSpans.get(spanId);
    if (span) {
      span.endTime = Date.now();
      span.durationMs = span.endTime - span.startTime;
      this.activeSpans.delete(spanId);
    }
  }

  /** Add a tag (dimension) to an active span. */
  addTag(spanId: string, key: string, value: string | number): void {
    const span = this.activeSpans.get(spanId);
    if (span) span.tags[key] = value;
  }

  /** Add a log entry to an active span. */
  log(spanId: string, message: string): void {
    const span = this.activeSpans.get(spanId);
    if (span) span.logs.push({ time: Date.now(), message });
  }

  /** Export all spans (closed + still-open) with durations. */
  export(): TraceSpan[] {
    return this.spans.map((s) => ({
      ...s,
      durationMs: s.endTime ? s.endTime - s.startTime : undefined,
    }));
  }

  /** Export as JSON Lines string (one JSON object per line). */
  exportJsonl(): string {
    return this.export()
      .map((s) => JSON.stringify(s))
      .join('\n');
  }

  private generateId(): string {
    // 12-char random base36 — good enough for local tracing; not UUID-grade
    // but collision probability is negligible for single-run spans.
    return Math.random().toString(36).substring(2, 14);
  }
}
