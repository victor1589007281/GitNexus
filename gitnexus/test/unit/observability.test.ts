import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';
import { PipelineTracer } from '../../src/core/ingestion/observability/pipeline-trace.js';
import { PhaseMetricsCollector } from '../../src/core/ingestion/observability/phase-metrics.js';
import {
  closeSyncLogger,
  getSyncLogPath,
  initSyncLogger,
  isSyncLoggerInitialized,
  syncLog,
} from '../../src/core/ingestion/utils/sync-logger.js';
import { yieldEvery, resetYieldCounter } from '../../src/core/ingestion/utils/yield-control.js';
import { runPipeline } from '../../src/core/ingestion/pipeline-phases/runner.js';
import type { PipelineContext, PipelinePhase } from '../../src/core/ingestion/pipeline-phases/types.js';
import { createKnowledgeGraph } from '../../src/core/graph/graph.js';

const tmpDirs: string[] = [];

function makeTmpDir(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'gitnexus-observability-'));
  tmpDirs.push(dir);
  return dir;
}

afterEach(() => {
  closeSyncLogger();
  for (const dir of tmpDirs.splice(0)) {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe('PipelineTracer', () => {
  it('records nested spans with tags and logs', () => {
    const tracer = new PipelineTracer('trace-test');
    const root = tracer.startSpan('pipeline');
    const child = tracer.startSpan('parse', root);
    tracer.log(child, 'started');
    tracer.addTag(child, 'fileCount', 12);
    tracer.endSpan(child);
    tracer.endSpan(root);

    const spans = tracer.export();
    expect(spans).toHaveLength(2);
    const childSpan = spans.find((s) => s.name === 'parse');
    expect(childSpan?.parentSpanId).toBe(root);
    expect(childSpan?.tags.fileCount).toBe(12);
    expect(childSpan?.logs.map((l) => l.message)).toEqual(['started']);
    expect(childSpan?.durationMs).toBeGreaterThanOrEqual(0);
  });

  it('exports one JSON object per line', () => {
    const tracer = new PipelineTracer('trace-jsonl');
    const span = tracer.startSpan('scan');
    tracer.endSpan(span);

    const lines = tracer.exportJsonl().split('\n');
    expect(lines).toHaveLength(1);
    expect(JSON.parse(lines[0]).name).toBe('scan');
  });
});

describe('PhaseMetricsCollector', () => {
  it('finalizes sub-phase throughput and errors', async () => {
    const metrics = new PhaseMetricsCollector('unit');
    metrics.startSubPhase('walk');
    await new Promise((resolve) => setTimeout(resolve, 5));
    metrics.endSubPhase(50);
    metrics.recordProgress(50);
    metrics.recordError('recoverable hiccup', true);

    const snapshot = metrics.finalize();
    expect(snapshot.phaseName).toBe('unit');
    expect(snapshot.subPhases).toHaveLength(1);
    expect(snapshot.subPhases[0].itemCount).toBe(50);
    expect(snapshot.subPhases[0].throughput).toBeGreaterThan(0);
    expect(snapshot.itemsProcessed).toBe(50);
    expect(snapshot.errors).toEqual([
      expect.objectContaining({ message: 'recoverable hiccup', recoverable: true }),
    ]);
    expect(snapshot.durationMs).toBeGreaterThanOrEqual(0);
  });
});

describe('sync logger', () => {
  it('writes entries synchronously and is idempotent to initialize', () => {
    const dir = makeTmpDir();
    initSyncLogger(dir);
    initSyncLogger(makeTmpDir()); // second call keeps the first path
    expect(isSyncLoggerInitialized()).toBe(true);

    syncLog('pipeline', 'hello', { detail: 'parse' });
    closeSyncLogger();

    expect(getSyncLogPath()).toBe(path.join(dir, 'sync-phase.log'));
    const lines = fs
      .readFileSync(path.join(dir, 'sync-phase.log'), 'utf-8')
      .trim()
      .split('\n');
    expect(lines).toHaveLength(1);
    expect(JSON.parse(lines[0])).toEqual(
      expect.objectContaining({ phase: 'pipeline', message: 'hello', detail: 'parse' }),
    );
  });
});

describe('yield control', () => {
  it('yields only every n calls and resets', async () => {
    resetYieldCounter();
    expect(yieldEvery(2)).toBeUndefined();
    const promise = yieldEvery(2);
    expect(promise).toBeInstanceOf(Promise);
    await promise;
    resetYieldCounter();
    expect(yieldEvery(1)).toBeInstanceOf(Promise);
  });
});

describe('runner tracing', () => {
  const makeCtx = (tracer?: PipelineTracer): PipelineContext => ({
    repoPath: '/tmp/does-not-matter',
    graph: createKnowledgeGraph(),
    onProgress: () => {},
    pipelineStart: Date.now(),
    tracer,
  });

  const phase = (name: string, execute: () => Promise<unknown>): PipelinePhase => ({
    name,
    deps: [],
    execute,
  });

  it('emits one span per executed phase when a tracer is present', async () => {
    const tracer = new PipelineTracer('runner');
    const results = await runPipeline(
      [phase('alpha', async () => 1), phase('beta', async () => 2)],
      makeCtx(tracer),
    );

    expect(results.size).toBe(2);
    const spans = tracer.export();
    expect(spans.map((s) => s.name).sort()).toEqual(['alpha', 'beta']);
    for (const span of spans) {
      expect(span.tags.status).toBe('ok');
      expect(span.durationMs).toBeGreaterThanOrEqual(0);
      expect(span.endTime).toBeDefined();
    }
  });

  it('closes the span with an error tag when the phase throws', async () => {
    const tracer = new PipelineTracer('runner-fail');
    await expect(
      runPipeline([phase('boom', async () => Promise.reject(new Error('nope')))], makeCtx(tracer)),
    ).rejects.toThrow("Phase 'boom' failed: nope");

    const [span] = tracer.export();
    expect(span.name).toBe('boom');
    expect(span.tags.status).toBe('error');
    expect(span.endTime).toBeDefined();
  });

  it('adds per-phase metrics only when tracing is enabled', async () => {
    const traced = await runPipeline([phase('alpha', async () => 1)], makeCtx(new PipelineTracer('m')));
    expect(traced.get('alpha')?.metrics?.phaseName).toBe('alpha');

    const untraced = await runPipeline([phase('alpha', async () => 1)], makeCtx());
    expect(untraced.get('alpha')?.metrics).toBeUndefined();
  });
});
