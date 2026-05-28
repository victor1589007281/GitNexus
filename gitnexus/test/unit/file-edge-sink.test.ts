import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { FileEdgeSink } from '../../src/core/ingestion/graph/file-edge-sink.js';
import { CompactEdgeKind } from '../../src/core/ingestion/graph/compact-edge-store.js';

describe('FileEdgeSink', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'gitnexus-sink-'));
  });

  afterEach(() => {
    try {
      fs.rmSync(tmpDir, { recursive: true });
    } catch {
      // ignore
    }
  });

  it('round-trips a batch without reasons', async () => {
    const sink = new FileEdgeSink(tmpDir);
    const batch = {
      nodePool: ['a', 'b', 'c'],
      sourceIds: new Uint32Array([0, 1]),
      targetIds: new Uint32Array([1, 2]),
      edgeKinds: new Uint8Array([CompactEdgeKind.CALLS, CompactEdgeKind.IMPORTS]),
      metadata: [undefined, { line: 1, column: 2, confidence: 0.9 }],
    };

    await sink.appendBatch(batch);
    const read = [];
    for await (const b of sink.readAll()) {
      read.push(b);
    }
    await sink.close();

    expect(read).toHaveLength(1);
    const r = read[0]!;
    expect(r.nodePool).toEqual(batch.nodePool);
    expect(Array.from(r.sourceIds)).toEqual(Array.from(batch.sourceIds));
    expect(Array.from(r.targetIds)).toEqual(Array.from(batch.targetIds));
    expect(Array.from(r.edgeKinds)).toEqual(Array.from(batch.edgeKinds));
    expect(r.metadata[0]).toBeUndefined();
    expect(r.metadata[1]).toEqual({ line: 1, column: 2, confidence: expect.closeTo(0.9, 1) });
    expect(r.reasonPool).toBeUndefined();
    expect(r.reasonIds).toBeUndefined();
  });

  it('round-trips a batch with reasons', async () => {
    const sink = new FileEdgeSink(tmpDir);
    const batch = {
      nodePool: ['x', 'y'],
      sourceIds: new Uint32Array([0, 0]),
      targetIds: new Uint32Array([1, 1]),
      edgeKinds: new Uint8Array([CompactEdgeKind.CALLS, CompactEdgeKind.CALLS]),
      metadata: [undefined, undefined],
      reasonPool: ['reason-a', 'reason-b'],
      reasonIds: [0, 1],
    };

    await sink.appendBatch(batch);
    const read = [];
    for await (const b of sink.readAll()) {
      read.push(b);
    }
    await sink.close();

    expect(read).toHaveLength(1);
    const r = read[0]!;
    expect(r.nodePool).toEqual(batch.nodePool);
    expect(r.reasonPool).toEqual(batch.reasonPool);
    expect(r.reasonIds).toEqual(batch.reasonIds);
  });

  it('round-trips undefined reason ids', async () => {
    const sink = new FileEdgeSink(tmpDir);
    const batch = {
      nodePool: ['x', 'y'],
      sourceIds: new Uint32Array([0, 0]),
      targetIds: new Uint32Array([1, 1]),
      edgeKinds: new Uint8Array([CompactEdgeKind.CALLS, CompactEdgeKind.CALLS]),
      metadata: [undefined, undefined],
      reasonPool: ['reason-a'],
      reasonIds: [undefined, 0],
    };

    await sink.appendBatch(batch);
    const read = [];
    for await (const b of sink.readAll()) {
      read.push(b);
    }
    await sink.close();

    const r = read[0]!;
    expect(r.reasonIds).toEqual([undefined, 0]);
  });

  it('appends multiple batches', async () => {
    const sink = new FileEdgeSink(tmpDir);
    await sink.appendBatch({
      nodePool: ['a'],
      sourceIds: new Uint32Array([0]),
      targetIds: new Uint32Array([0]),
      edgeKinds: new Uint8Array([CompactEdgeKind.CALLS]),
      metadata: [undefined],
    });
    await sink.appendBatch({
      nodePool: ['b'],
      sourceIds: new Uint32Array([0]),
      targetIds: new Uint32Array([0]),
      edgeKinds: new Uint8Array([CompactEdgeKind.IMPORTS]),
      metadata: [undefined],
    });

    const read = [];
    for await (const b of sink.readAll()) {
      read.push(b);
    }
    await sink.close();

    expect(read).toHaveLength(2);
    expect(read[0]!.nodePool).toEqual(['a']);
    expect(read[1]!.nodePool).toEqual(['b']);
  });

  it('deletes file on close', async () => {
    const sink = new FileEdgeSink(tmpDir);
    await sink.appendBatch({
      nodePool: ['a'],
      sourceIds: new Uint32Array([0]),
      targetIds: new Uint32Array([0]),
      edgeKinds: new Uint8Array([CompactEdgeKind.CALLS]),
      metadata: [undefined],
    });
    const p = sink.sinkPath;
    expect(fs.existsSync(p)).toBe(true);
    await sink.close();
    expect(fs.existsSync(p)).toBe(false);
  });

  it('supports recovery via openExisting', async () => {
    const sink1 = new FileEdgeSink(tmpDir);
    await sink1.appendBatch({
      nodePool: ['a'],
      sourceIds: new Uint32Array([0]),
      targetIds: new Uint32Array([0]),
      edgeKinds: new Uint8Array([CompactEdgeKind.CALLS]),
      metadata: [undefined],
    });
    const p = sink1.sinkPath;
    // Intentionally do NOT close sink1 so the file stays on disk.

    // Re-open for append (simulate recovery).
    const sink2 = FileEdgeSink.openExisting(p);
    await sink2.appendBatch({
      nodePool: ['b'],
      sourceIds: new Uint32Array([0]),
      targetIds: new Uint32Array([0]),
      edgeKinds: new Uint8Array([CompactEdgeKind.IMPORTS]),
      metadata: [undefined],
    });

    const read = [];
    for await (const b of sink2.readAll()) {
      read.push(b);
    }
    await sink2.close();

    expect(read).toHaveLength(2);
  });
});
