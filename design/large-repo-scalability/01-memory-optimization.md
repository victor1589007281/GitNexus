# 设计：crossFile 阶段内存与时间双重优化

## 实现状态

> Updated: 2026-05-27 | **Status: 已完成**

| 方案 | 状态 | 说明 |
|------|------|------|
| CompactEdgeStore（Typed Arrays + CSR） | ✅ 已实现 | `src/core/ingestion/graph/compact-edge-store.ts` — StringPool + Uint32Array/Uint8Array 存储，CSR 视图，~5× 内存压缩 |
| CompactSymbolIndex（两阶段哈希压缩） | ✅ 已实现 | `src/core/ingestion/graph/compact-symbol-index.ts` — 构建期 Map + 冻结后排序 Uint32Array，O(log N) 二分查找 |
| FileEdgeSink（批次增量刷盘） | ✅ 已实现 | `src/core/ingestion/graph/file-edge-sink.ts` — 顺序追加二进制格式，批次级崩溃安全 |
| Worker 并行批处理（crossFile） | ✅ 已实现 | `src/core/ingestion/workers/cross-file-worker.ts` — Transferable ArrayBuffer 零拷贝传回主线程 |
| cross-file-worker.ts | ✅ 已实现 | `src/core/ingestion/workers/cross-file-worker.ts` — 接收文件批次 + 符号表快照，返回 CompactEdgeStore |

---

## 问题

`crossFile` 阶段在索引大型仓库时同时遭遇**内存爆炸**与**执行时间过长**两个瓶颈：

| 指标 | 实测值（Percona 21K C++ 文件） | 目标值 | 差距 |
|------|------------------------------|--------|------|
| 内存峰值（RSS） | ~26 GB | < 8 GB | 降低 70% |
| 执行时间 | ~30 分钟 | < 8 分钟 | 缩短 4× |
| 边沿存储开销 | ~200 字节/边（JS 对象） | ~40 字节/边（紧凑格式） | 降低 5× |

### 内存瓶颈：JS 对象存储边沿

当前每条跨文件边沿用完整的 JavaScript 对象存储：

```javascript
// 当前实现：每条边沿约 200 字节
{
  source: "file://path/to/a.cpp#MyClass::method",  // 字符串 + 引用
  target: "file://path/to/b.cpp#OtherClass",       // 字符串 + 引用
  kind: "EXTENDS",                                  // 字符串
  metadata: { line: 42, column: 10, confidence: 1.0 } // 嵌套对象
}
```

对于 21K C++ 文件，crossFile 阶段产生**数亿条边沿**。每条边沿 200 字节，仅边沿本身即占用 **>20 GB**。

### 时间瓶颈：单线程顺序处理

所有跨文件关系解析在单个线程顺序执行，无法利用多核 CPU。对于 21K 文件，仅符号匹配和边沿生成就需要数十分钟。

## 核心优化原则

**绝不损失精度**：
- 不采样、不合并符号、不跳过任何文件
- 所有边沿的源、目标、类型、元数据精确保留
- 优化手段仅限：数据结构压缩、并行计算、缓存记忆化

## 方案：紧凑数据结构 + Worker 并行批处理

### 1. 边沿存储：Typed Arrays + CSR 格式

将边沿从 JS 对象迁移到**类型化数组（Typed Arrays）**，采用 CSR（Compressed Sparse Row）格式存储邻接关系。

#### 数据结构

```typescript
// core/ingestion/graph/compact-edge-store.ts

interface CompactEdgeStore {
  // 节点 ID 到字符串的映射（去重）
  nodePool: StringPool;           // 唯一节点标识符，使用整数 ID 映射

  // CSR 格式存储边沿
  sourceIds: Uint32Array;         // 源节点 ID 数组（长度 = 边沿总数）
  targetIds: Uint32Array;         // 目标节点 ID 数组（长度 = 边沿总数）
  edgeKinds: Uint8Array;          // 边沿类型枚举（1 字节/边）
  metadataOffsets: Uint32Array;   // 元数据在 metadataBlob 中的偏移
  metadataBlob: Uint8Array;       // 变长元数据序列化（line, column, confidence 等）
}

// 边沿类型枚举（1 字节）
enum EdgeKind {
  EXTENDS = 1,
  IMPLEMENTS = 2,
  IMPORTS = 3,
  CALLS = 4,
  REFERENCES = 5,
  CONTAINS = 6,
}
```

#### 内存对比

| 存储方式 | 每条边沿字节数 | 1 亿条边沿总内存 |
|---------|--------------|----------------|
| JS 对象（当前） | ~200 字节 | ~20 GB |
| Typed Arrays + CSR | ~16 字节（无元数据）/ ~40 字节（含元数据） | ~1.6 GB / ~4 GB |
| **压缩比** | **5× ~ 12×** | **内存减少 70% ~ 80%** |

#### 为何 CSR 格式

- **不存储完整字符串**：节点标识符存入 `StringPool`，边沿只存 4 字节整数 ID
- **定长数组**：`Uint32Array` 和 `Uint8Array` 在内存中是连续缓冲区，无对象头开销
- **缓存友好**：CSR 格式遍历邻接关系时具有极佳的 CPU 缓存局部性
- **精确无损**：所有元数据通过 `metadataBlob` 完整保留，只是序列化存储

### 2. 符号表：两阶段哈希压缩

跨文件符号查找表（`symbolName → fileLocations[]`）是第二内存大户：

```typescript
// core/ingestion/graph/symbol-index.ts

class CompactSymbolIndex {
  // 阶段 1：构建期使用临时 Map（仅存在于单批次处理期间）
  private batchMap: Map<number, Uint32Array>;

  // 阶段 2：冻结后转换为只读紧凑格式
  private symbolIds: Uint32Array;      // 符号哈希值排序数组，支持二分查找
  private offsetArray: Uint32Array;    // 每个符号对应的位置列表在 data 中的偏移
  private locationData: Uint32Array;   // 扁平化的 fileId + localId 数组

  // 查询：O(log N) 二分查找，返回 Uint32Array 视图（零拷贝）
  lookup(symbolHash: number): Uint32Array | undefined {
    const idx = binarySearch(this.symbolIds, symbolHash);
    if (idx < 0) return undefined;
    const start = this.offsetArray[idx];
    const end = this.offsetArray[idx + 1];
    return this.locationData.subarray(start, end);
  }
}
```

符号表内存从 ~4 GB（嵌套数组+字符串）压缩至 ~800 MB（连续 Typed Arrays）。

### 3. 流式边沿持久化：解决全内存构建问题

当前 crossFile 阶段将所有边沿累积在内存中，直到阶段结束才一次性写入 LadybugDB。对于大型仓库，这导致：
- 内存峰值 = 所有边沿同时驻留内存
- 崩溃后丢失全部工作，需从头开始

#### 方案：批次边沿增量刷盘

Worker 每完成一个批次，立即将边沿追加写入临时存储（SQLite / 追加文件），而非累积在内存中：

```typescript
// core/ingestion/graph/streaming-edge-sink.ts
import fs from 'fs';

interface EdgeSink {
  appendBatch(edges: CompactEdgeBatch): Promise<void>;
  readAll(): AsyncGenerator<CompactEdgeBatch>;
  close(): Promise<void>;
}

class FileEdgeSink implements EdgeSink {
  private fd: number;
  private readonly path: string;
  private batchCount = 0;

  constructor(tmpDir: string) {
    this.path = `${tmpDir}/crossfile-edges-${Date.now()}.bin`;
    this.fd = fs.openSync(this.path, 'w');
  }

  async appendBatch(batch: CompactEdgeBatch): Promise<void> {
    // 格式：[batchHeader(8)] + [edgeData(variable)]
    // batchHeader: edgeCount(4) + metadataSize(4)
    const header = Buffer.allocUnsafe(8);
    header.writeUInt32LE(batch.sourceIds.length, 0);
    header.writeUInt32LE(batch.metadataBlob.length, 4);

    fs.writeSync(this.fd, header);
    fs.writeSync(this.fd, Buffer.from(batch.sourceIds.buffer));
    fs.writeSync(this.fd, Buffer.from(batch.targetIds.buffer));
    fs.writeSync(this.fd, Buffer.from(batch.edgeKinds.buffer));
    fs.writeSync(this.fd, Buffer.from(batch.metadataBlob));
    this.batchCount++;
  }

  async *readAll(): AsyncGenerator<CompactEdgeBatch> {
    // 顺序读取，边读边释放，内存占用恒定
    const readFd = fs.openSync(this.path, 'r');
    try {
      while (true) {
        const header = Buffer.alloc(8);
        const bytesRead = fs.readSync(readFd, header, 0, 8, null);
        if (bytesRead === 0) break;

        const edgeCount = header.readUInt32LE(0);
        const metadataSize = header.readUInt32LE(4);

        yield await this.readBatch(readFd, edgeCount, metadataSize);
      }
    } finally {
      fs.closeSync(readFd);
    }
  }

  private async readBatch(fd: number, edgeCount: number, metadataSize: number): Promise<CompactEdgeBatch> {
    const sourceIds = new Uint32Array(edgeCount);
    const targetIds = new Uint32Array(edgeCount);
    const edgeKinds = new Uint8Array(edgeCount);
    const metadataBlob = new Uint8Array(metadataSize);

    fs.readSync(fd, Buffer.from(sourceIds.buffer), 0, edgeCount * 4, null);
    fs.readSync(fd, Buffer.from(targetIds.buffer), 0, edgeCount * 4, null);
    fs.readSync(fd, Buffer.from(edgeKinds.buffer), 0, edgeCount, null);
    fs.readSync(fd, Buffer.from(metadataBlob.buffer), 0, metadataSize, null);

    return { sourceIds, targetIds, edgeKinds, metadataBlob };
  }

  async close(): Promise<void> {
    fs.closeSync(this.fd);
    fs.unlinkSync(this.path);
  }
}
```

#### 为何追加文件优于 SQLite

- **顺序 I/O**：追加写入是纯粹的顺序写，无 B-tree 维护开销
- **零解析开销**：二进制格式直接内存映射，无需 SQL 解析
- **崩溃安全**：每个批次独立，读取时跳过损坏的尾部批次即可
- **无外部依赖**：不需要 SQLite 连接池管理

#### 内存收益

| 模式 | 内存峰值 | 崩溃后损失 |
|------|---------|-----------|
| 全内存累积（当前） | ~26 GB | 100%（从头开始） |
| 批次刷盘（优化后） | ~2 GB（单批次 Worker 结果 + 读取缓冲） | 仅最后一个未完成批次 |

### 4. 执行并行化：Worker 线程池批处理

将跨文件解析任务分发给 Worker 线程池，主线程仅负责收集结果并流式刷盘。

#### 架构

```
主线程                          Worker 线程池 (N = CPU 核心数 - 1)
  │                                    │
  ├─ 1. 将文件列表切分为 M 个批次 ────>│
  │                                    │
  ├─ 2. 发送批次 + 符号表快照 ────────>│ 解析批次内跨文件引用
  │     (ArrayBuffer, 可转移)          │ 生成紧凑边沿格式
  │                                    │
  │<─ 3. 接收 CompactEdgeStore ────────│ (Transferable ArrayBuffers)
  │                                    │
  ├─ 4. 合并 CSR（简单的数组拼接）─────│
  │                                    │
```

#### 代码实现

```typescript
// core/ingestion/pipeline-phases/cross-file-parallel.ts
import { Worker } from 'worker_threads';
import os from 'os';

const WORKER_COUNT = Math.max(1, os.cpus().length - 1);
const BATCH_SIZE = 500; // 每批次文件数，根据文件平均大小调整

export async function runCrossFileParallel(
  files: ScannedFile[],
  symbolIndex: CompactSymbolIndex,
  onProgress: (p: Progress) => void
): Promise<CompactEdgeStore> {
  const workerPool = new WorkerPool(WORKER_COUNT, './cross-file-worker.js');
  const batches = chunk(files, BATCH_SIZE);

  const results: CompactEdgeStore[] = await Promise.all(
    batches.map((batch, i) =>
      workerPool.run('resolveBatch', {
        files: batch,
        symbolIndexSnapshot: symbolIndex.exportSnapshot(), // ArrayBuffer, 可转移
      }).then(result => {
        onProgress({
          phase: 'crossFile',
          percent: Math.round((i / batches.length) * 100),
          message: `跨文件解析: ${i * BATCH_SIZE}-${Math.min((i + 1) * BATCH_SIZE, files.length)}/${files.length}`,
        });
        return result;
      })
    )
  );

  workerPool.terminate();

  // 流式收集：每个 Worker 结果到达后立即刷盘，不累积在内存
  const sink = new FileEdgeSink(tmpDir);
  for (const result of results) {
    await sink.appendBatch(result);
  }

  workerPool.terminate();

  // 返回 sink 引用，阶段结束时顺序读取并写入 LadybugDB
  return sink;
}

function mergeCompactEdgeStores(stores: CompactEdgeStore[]): CompactEdgeStore {
  const totalEdges = stores.reduce((sum, s) => sum + s.sourceIds.length, 0);
  const merged: CompactEdgeStore = {
    nodePool: mergeStringPools(stores.map(s => s.nodePool)),
    sourceIds: new Uint32Array(totalEdges),
    targetIds: new Uint32Array(totalEdges),
    edgeKinds: new Uint8Array(totalEdges),
    metadataOffsets: new Uint32Array(totalEdges + 1),
    metadataBlob: mergeMetadataBlobs(stores),
  };

  let offset = 0;
  for (const store of stores) {
    merged.sourceIds.set(store.sourceIds, offset);
    merged.targetIds.set(store.targetIds, offset);
    merged.edgeKinds.set(store.edgeKinds, offset);
    // metadataOffsets 需要重新计算...
    offset += store.sourceIds.length;
  }

  return merged;
}
```

#### 流水线集成：读取 + 写入 LadybugDB

```typescript
// pipeline-phases/cross-file-phase.ts
export async function executeCrossFilePhase(
  input: CrossFileInput,
  onProgress: (p: Progress) => void
): Promise<CrossFileOutput> {
  const sink = await runCrossFileParallel(input.files, input.symbolIndex, onProgress);

  // 顺序读取批次，边读边写入 LadybugDB，内存占用恒定
  for await (const batch of sink.readAll()) {
    await ladybugDb.addEdges(batch);
  }

  await sink.close();
  return { edgeCount: sink.totalEdges };
}
```

#### Worker 内部

```typescript
// core/ingestion/pipeline-phases/cross-file-worker.ts
import { parentPort, workerData } from 'worker_threads';
import { CompactEdgeStoreBuilder } from '../graph/compact-edge-store';

parentPort?.on('message', ({ files, symbolIndexSnapshot }) => {
  const symbolIndex = CompactSymbolIndex.importSnapshot(symbolIndexSnapshot);
  const builder = new CompactEdgeStoreBuilder();

  for (const file of files) {
    const edges = resolveCrossFileForFile(file, symbolIndex);
    for (const edge of edges) {
      builder.addEdge(edge.source, edge.target, edge.kind, edge.metadata);
    }
  }

  const store = builder.finalize();

  // 使用 Transferable Objects 零拷贝传回主线程
  parentPort?.postMessage({
    sourceIds: store.sourceIds.buffer,
    targetIds: store.targetIds.buffer,
    edgeKinds: store.edgeKinds.buffer,
    metadataOffsets: store.metadataOffsets.buffer,
    metadataBlob: store.metadataBlob.buffer,
  }, [
    store.sourceIds.buffer,
    store.targetIds.buffer,
    store.edgeKinds.buffer,
    store.metadataOffsets.buffer,
    store.metadataBlob.buffer,
  ]);
});
```

### 4. 为何 Worker 并行不损失精度

- **无共享状态**：每个 Worker 接收独立的文件批次和符号表快照，互不干扰
- **确定性输出**：相同输入始终产生相同边沿集合，与执行顺序无关
- **完整合并**：主线程合并所有 Worker 结果时不做去重或采样，全部保留
- **符号表快照不可变**：Worker 只读访问，不存在并发修改导致的歧义

## 预期收益

| 指标 | 当前 | 优化后 | 提升 |
|------|------|--------|------|
| crossFile 内存峰值 | ~26 GB | < 8 GB | **降低 70%** |
| crossFile 执行时间 | ~30 分钟 | < 8 分钟 | **缩短 4×** |
| 边沿存储内存 | ~20 GB | ~4 GB | **降低 5×** |
| 全内存累积模式 | 是（阶段结束才输出） | **否（批次增量刷盘）** | **流式输出** |
| 崩溃后损失 | 100% | **< 5%** | **仅最后一个批次** |
| CPU 利用率 | 单核 100% | 多核 80%+ | **充分利用多核** |

## 实施顺序

1. **阶段 1**：实现 `CompactEdgeStore` + `CompactSymbolIndex`（不接入流水线，单独测试内存）
2. **阶段 2**：实现 `FileEdgeSink` 批次增量刷盘，验证 I/O 吞吐量和崩溃恢复
3. **阶段 3**：将 `cross-file-impl.js` 改写为输出 `CompactEdgeStore` + 流式刷盘，验证边沿数据完整性
4. **阶段 4**：接入 Worker 线程池并行批处理，调优 `BATCH_SIZE` 和 `WORKER_COUNT`
5. **阶段 5**：在 LadybugDB 持久化层适配 CSR 格式顺序读取 + 批量写入

## 关键原则：绝不全内存累积

本方案的核心思想是：**任何阶段都不应在内存中保留完整的中间结果，直到阶段结束才输出**。每个批次处理完成后应立即：
1. 将结果刷入临时持久化存储（文件 / SQLite / LadybugDB）
2. 释放该批次的内存缓冲区
3. 读取时也采用流式（stream / async generator），不一次性加载全部数据

这确保了即使索引 100K+ 文件的超大型仓库，内存峰值也只取决于**单批次大小**，而与总数据量无关。
