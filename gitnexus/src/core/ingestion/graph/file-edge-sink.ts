/**
 * FileEdgeSink — batch incremental flush to disk for cross-file edges.
 *
 * Instead of accumulating all edges in memory until the phase ends,
 * each batch is appended to a temporary binary file immediately.
 * Memory peak depends only on batch size, not total edge count.
 *
 * Format per batch (v2):
 *   [header: 21 bytes]
 *     version       : uint8    (1 byte)  — value 2
 *     edgeCount     : uint32le (4 bytes)
 *     metadataSize  : uint32le (4 bytes)
 *     nodePoolSize  : uint32le (4 bytes)
 *     reasonPoolSize: uint32le (4 bytes)
 *     reasonIdsCount: uint32le (4 bytes)
 *   [nodePool: variable]
 *     For each node string:
 *       strLen      : uint32le
 *       strBytes    : utf-8 bytes
 *   [sourceIds: edgeCount * 4 bytes]
 *   [targetIds: edgeCount * 4 bytes]
 *   [edgeKinds: edgeCount bytes]
 *   [metadataBlob: metadataSize bytes]
 *   [reasonPool: variable]  (only if reasonPoolSize > 0)
 *     Same layout as nodePool.
 *   [reasonIds: reasonIdsCount * 4 bytes]  (only if reasonIdsCount > 0)
 *     Each entry is uint32le; 0xFFFFFFFF means undefined.
 *
 * @module
 */

import fs from 'node:fs';
import path from 'node:path';
import type { CompactEdgeMeta } from './compact-edge-store.js';

const HEADER_SIZE = 21;
const FORMAT_VERSION = 2;
const REASON_ID_UNDEFINED = 0xffffffff;

export interface CompactEdgeBatch {
  readonly sourceIds: Uint32Array;
  readonly targetIds: Uint32Array;
  readonly edgeKinds: Uint8Array;
  readonly metadata: ReadonlyArray<CompactEdgeMeta | undefined>;
  readonly nodePool: readonly string[];
  /** Optional reason string pool (deduplicated). */
  readonly reasonPool?: readonly string[];
  /** Optional reason index per edge (index into reasonPool, or undefined). */
  readonly reasonIds?: readonly (number | undefined)[];
}

export interface EdgeSink {
  appendBatch(batch: CompactEdgeBatch): Promise<void>;
  readAll(): AsyncGenerator<CompactEdgeBatch>;
  close(): Promise<void>;
}

/** File-backed edge sink with sequential append I/O. */
export class FileEdgeSink implements EdgeSink {
  private fd: number;
  private filePath: string;
  private batchCount = 0;
  private closed = false;

  constructor(tmpDir: string, suffix = `${Date.now()}`) {
    this.filePath = path.join(tmpDir, `crossfile-edges-${suffix}.bin`);
    this.fd = fs.openSync(this.filePath, 'w');
  }

  /** Open an existing sink file for append (recovery mode). */
  static openExisting(filePath: string): FileEdgeSink {
    const sink = Object.create(FileEdgeSink.prototype) as FileEdgeSink;
    sink.filePath = filePath;
    sink.fd = fs.openSync(filePath, 'a');
    sink.batchCount = 0;
    sink.closed = false;
    return sink;
  }

  get totalBatches(): number {
    return this.batchCount;
  }

  get sinkPath(): string {
    return this.filePath;
  }

  appendBatch(batch: CompactEdgeBatch): Promise<void> {
    if (this.closed) throw new Error('FileEdgeSink already closed');

    const edgeCount = batch.sourceIds.length;
    const metadataBlob = serializeMetadata(batch.metadata);
    const metadataSize = metadataBlob.length;

    // Serialize node pool.
    const nodePoolChunks: Buffer[] = [];
    let nodePoolSize = 0;
    for (const str of batch.nodePool) {
      const buf = Buffer.from(str, 'utf-8');
      const lenBuf = Buffer.allocUnsafe(4);
      lenBuf.writeUInt32LE(buf.length, 0);
      nodePoolChunks.push(lenBuf, buf);
      nodePoolSize += 4 + buf.length;
    }

    // Serialize reason pool.
    const reasonPoolChunks: Buffer[] = [];
    let reasonPoolSize = 0;
    const reasonPool = batch.reasonPool ?? [];
    for (const str of reasonPool) {
      const buf = Buffer.from(str, 'utf-8');
      const lenBuf = Buffer.allocUnsafe(4);
      lenBuf.writeUInt32LE(buf.length, 0);
      reasonPoolChunks.push(lenBuf, buf);
      reasonPoolSize += 4 + buf.length;
    }

    // Serialize reason ids.
    const reasonIds = batch.reasonIds ?? [];
    const reasonIdsCount = reasonIds.length;
    const reasonIdsBuf = Buffer.alloc(reasonIdsCount * 4);
    for (let i = 0; i < reasonIdsCount; i++) {
      const id = reasonIds[i];
      reasonIdsBuf.writeUInt32LE(id === undefined ? REASON_ID_UNDEFINED : id, i * 4);
    }

    // Header v2.
    const header = Buffer.allocUnsafe(HEADER_SIZE);
    header.writeUInt8(FORMAT_VERSION, 0);
    header.writeUInt32LE(edgeCount, 1);
    header.writeUInt32LE(metadataSize, 5);
    header.writeUInt32LE(nodePoolSize, 9);
    header.writeUInt32LE(reasonPoolSize, 13);
    header.writeUInt32LE(reasonIdsCount, 17);

    fs.writeSync(this.fd, header);
    for (const chunk of nodePoolChunks) {
      fs.writeSync(this.fd, chunk);
    }
    fs.writeSync(this.fd, Buffer.from(batch.sourceIds.buffer));
    fs.writeSync(this.fd, Buffer.from(batch.targetIds.buffer));
    fs.writeSync(this.fd, Buffer.from(batch.edgeKinds.buffer));
    fs.writeSync(this.fd, metadataBlob);
    for (const chunk of reasonPoolChunks) {
      fs.writeSync(this.fd, chunk);
    }
    if (reasonIdsCount > 0) {
      fs.writeSync(this.fd, reasonIdsBuf);
    }

    this.batchCount++;
    return Promise.resolve();
  }

  async *readAll(): AsyncGenerator<CompactEdgeBatch> {
    if (this.closed) {
      throw new Error('FileEdgeSink is closed; cannot read after close');
    }

    // Re-open read-only so append can continue concurrently if needed.
    const readFd = fs.openSync(this.filePath, 'r');
    try {
      let offset = 0;
      while (true) {
        const header = Buffer.alloc(HEADER_SIZE);
        const bytesRead = fs.readSync(readFd, header, 0, HEADER_SIZE, offset);
        if (bytesRead === 0) break;
        if (bytesRead < HEADER_SIZE) {
          // Truncated file — skip corrupted tail.
          break;
        }
        offset += HEADER_SIZE;

        const version = header.readUInt8(0);
        if (version !== FORMAT_VERSION) {
          throw new Error(`Unsupported FileEdgeSink format version: ${version}`);
        }
        const edgeCount = header.readUInt32LE(1);
        const metadataSize = header.readUInt32LE(5);
        const nodePoolSize = header.readUInt32LE(9);
        const reasonPoolSize = header.readUInt32LE(13);
        const reasonIdsCount = header.readUInt32LE(17);

        const batch = this.readBatch(
          readFd,
          offset,
          edgeCount,
          metadataSize,
          nodePoolSize,
          reasonPoolSize,
          reasonIdsCount,
        );
        offset +=
          nodePoolSize +
          edgeCount * 4 +
          edgeCount * 4 +
          edgeCount +
          metadataSize +
          reasonPoolSize +
          reasonIdsCount * 4;
        yield batch;
      }
    } finally {
      fs.closeSync(readFd);
    }
  }

  private readBatch(
    fd: number,
    offset: number,
    edgeCount: number,
    metadataSize: number,
    nodePoolSize: number,
    reasonPoolSize: number,
    reasonIdsCount: number,
  ): CompactEdgeBatch {
    // Read node pool.
    let poolOffset = 0;
    const poolBuf = Buffer.alloc(nodePoolSize);
    fs.readSync(fd, poolBuf, 0, nodePoolSize, offset);
    const nodePool: string[] = [];
    while (poolOffset < nodePoolSize) {
      const len = poolBuf.readUInt32LE(poolOffset);
      poolOffset += 4;
      nodePool.push(poolBuf.toString('utf-8', poolOffset, poolOffset + len));
      poolOffset += len;
    }
    offset += nodePoolSize;

    const sourceIds = new Uint32Array(edgeCount);
    const targetIds = new Uint32Array(edgeCount);
    const edgeKinds = new Uint8Array(edgeCount);

    fs.readSync(fd, Buffer.from(sourceIds.buffer), 0, edgeCount * 4, offset);
    offset += edgeCount * 4;
    fs.readSync(fd, Buffer.from(targetIds.buffer), 0, edgeCount * 4, offset);
    offset += edgeCount * 4;
    fs.readSync(fd, Buffer.from(edgeKinds.buffer), 0, edgeCount, offset);
    offset += edgeCount;

    const metadataBuf = Buffer.alloc(metadataSize);
    fs.readSync(fd, metadataBuf, 0, metadataSize, offset);
    const metadata = deserializeMetadata(metadataBuf, edgeCount);
    offset += metadataSize;

    // Read reason pool.
    const reasonPool: string[] = [];
    if (reasonPoolSize > 0) {
      const reasonPoolBuf = Buffer.alloc(reasonPoolSize);
      fs.readSync(fd, reasonPoolBuf, 0, reasonPoolSize, offset);
      let rpOffset = 0;
      while (rpOffset < reasonPoolSize) {
        const len = reasonPoolBuf.readUInt32LE(rpOffset);
        rpOffset += 4;
        reasonPool.push(reasonPoolBuf.toString('utf-8', rpOffset, rpOffset + len));
        rpOffset += len;
      }
      offset += reasonPoolSize;
    }

    // Read reason ids.
    const reasonIds: (number | undefined)[] = [];
    if (reasonIdsCount > 0) {
      const reasonIdsBuf = Buffer.alloc(reasonIdsCount * 4);
      fs.readSync(fd, reasonIdsBuf, 0, reasonIdsCount * 4, offset);
      for (let i = 0; i < reasonIdsCount; i++) {
        const id = reasonIdsBuf.readUInt32LE(i * 4);
        reasonIds.push(id === REASON_ID_UNDEFINED ? undefined : id);
      }
    }

    const batch: CompactEdgeBatch = {
      sourceIds,
      targetIds,
      edgeKinds,
      metadata,
      nodePool,
    };
    if (reasonPool.length > 0 || reasonIds.length > 0) {
      (batch as any).reasonPool = reasonPool;
      (batch as any).reasonIds = reasonIds;
    }
    return batch;
  }

  close(): Promise<void> {
    if (this.closed) return Promise.resolve();
    this.closed = true;
    fs.closeSync(this.fd);
    try {
      fs.unlinkSync(this.filePath);
    } catch {
      // Ignore cleanup errors.
    }
    return Promise.resolve();
  }
}

// ─── Metadata serialization ─────────────────────────────────────────────────

/** Metadata encoding: each optional meta → 5 bytes [line:2][col:2][conf:1].
 *  Absent meta is encoded as all 0xFF (sentinel).  */
const META_SENTINEL = 0xff;

function serializeMetadata(meta: ReadonlyArray<CompactEdgeMeta | undefined>): Buffer {
  const buf = Buffer.alloc(meta.length * 5);
  for (let i = 0; i < meta.length; i++) {
    const m = meta[i];
    const off = i * 5;
    if (m === undefined) {
      buf[off] = META_SENTINEL;
      buf[off + 1] = META_SENTINEL;
      buf[off + 2] = META_SENTINEL;
      buf[off + 3] = META_SENTINEL;
      buf[off + 4] = META_SENTINEL;
      continue;
    }
    buf.writeUInt16LE(Math.min(m.line, 0xffff), off);
    buf.writeUInt16LE(Math.min(m.column, 0xffff), off + 2);
    buf[off + 4] = Math.min(Math.floor(m.confidence * 255), 255);
  }
  return buf;
}

function deserializeMetadata(buf: Buffer, count: number): (CompactEdgeMeta | undefined)[] {
  const out: (CompactEdgeMeta | undefined)[] = [];
  for (let i = 0; i < count; i++) {
    const off = i * 5;
    if (buf[off] === META_SENTINEL) {
      out.push(undefined);
      continue;
    }
    out.push({
      line: buf.readUInt16LE(off),
      column: buf.readUInt16LE(off + 2),
      confidence: buf[off + 4]! / 255,
    });
  }
  return out;
}
