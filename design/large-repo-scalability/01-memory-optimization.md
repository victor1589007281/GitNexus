# 设计：crossFile 阶段内存优化

## 问题

`crossFile` 阶段在写入任何输出之前，在内存中构建所有跨文件符号关系。对于大型仓库（Percona：~21K C++ 文件），这会导致 RSS 内存峰值：

- 超过 24 GB 堆内存限制（GC 抖动在 ~23.2 GB RSS）
- 超过 32 GB 堆内存限制（GC 抖动在 ~26 GB RSS）
- 需要 48 GB 堆内存才能避免 GC 抖动（稳定在 ~26 GB RSS）

内存以图节点和边沿的形式保存在 JavaScript 堆中，在此阶段没有机会进行增量持久化或垃圾回收。

## 根本原因

`crossFile` 阶段（`pipeline-phases/cross-file.js` 和 `cross-file-impl.js`）累积：

1. 继承关系的 `EXTENDS` 边沿
2. 跨文件导入的 `IMPORTS` 边沿
3. 跨文件解析的符号查找表

所有这些都被缓冲在内存中的 `KnowledgeGraph` 对象中。图在整个阶段单调增长，仅在 `runFullAnalysis` 结束时才持久化到 LadybugDB。

##  proposed 解决方案

### 方案 A：流式边沿持久化（推荐）

不是在图对象中缓冲所有边沿，而是在发现边沿时将其写入 LadybugDB（或临时磁盘结构）。

**实现**：

```typescript
// 在 cross-file-impl.ts 中
class StreamingCrossFileResolver {
  private edgeBuffer: CrossFileEdge[] = [];
  private readonly BATCH_SIZE = 10_000;
  private readonly tempDb: TemporaryEdgeStore;

  async emitEdge(edge: CrossFileEdge): Promise<void> {
    this.edgeBuffer.push(edge);
    if (this.edgeBuffer.length >= this.BATCH_SIZE) {
      await this.flushBuffer();
    }
  }

  private async flushBuffer(): Promise<void> {
    await this.tempDb.insertEdges(this.edgeBuffer);
    this.edgeBuffer.length = 0; // 清除而不重新分配
  }

  async finalize(): Promise<void> {
    if (this.edgeBuffer.length > 0) {
      await this.flushBuffer();
    }
    // 以块为单位将边沿流回图中
    for await (const chunk of this.tempDb.iterateEdges(CHUNK_SIZE)) {
      for (const edge of chunk) {
        graph.addRelationship(edge);
      }
    }
  }
}
```

**优点**：
- 显著降低峰值堆内存使用量
- 能够索引任意大的仓库（内存受块大小限制）
- 对算法逻辑的更改最小

**缺点**：
- 需要临时存储机制
- 增加 I/O 开销
- 需要处理临时存储的崩溃恢复

### 方案 B：增量跨文件解析

分批处理文件（例如，每次 1000 个文件），解析每批的跨文件关系，写入结果，然后清除该批的中间数据。

**实现**：

```typescript
const BATCH_SIZE = 1_000;
const files = scannedFiles.filter(f => isCodeFile(f));

for (let i = 0; i < files.length; i += BATCH_SIZE) {
  const batch = files.slice(i, i + BATCH_SIZE);
  const batchRelationships = await resolveCrossFileBatch(batch, graph);
  
  // 立即写入批次结果
  for (const rel of batchRelationships) {
    graph.addRelationship(rel);
  }
  
  // 批次之间强制 GC 提示
  if (global.gc) {
    global.gc();
  }
  
  onProgress({
    phase: 'crossFile',
    percent: Math.round((i / files.length) * 100),
    message: `跨文件解析: ${i}-${i + batch.length}/${files.length}`,
  });
}
```

**优点**：
- 比完整流式处理更简单
- 将数据保留在图中（不需要临时存储）
- 自然的进度报告点

**缺点**：
- 内存减少量不如流式处理（图仍然累积最终边沿）
- 批次之间的跨文件引用可能需要两遍处理

### 方案 C：内存映射图存储

将内存中的 `KnowledgeGraph` 邻接表替换为边沿的内存映射或堆外数据结构。

**优点**：
- 对调用代码透明
- 不需要算法更改

**缺点**：
- 重大架构变更
- 对图遍历的性能影响
- 需要原生模块或 WASM

## 推荐方案

使用 SQLite 支持的临时边沿存储实现**方案 A（流式边沿持久化）**。SQLite 已在代码库中使用（解析缓存、嵌入），因此不会引入新的依赖项。临时数据库可以放在 `/tmp` 或 `.gitnexus/` 目录中，并在成功时清理。

对于 <5K 文件的仓库，将当前的内存路径保留为快速路径。

## 堆内存计算修复

更新调用编排器中的 `calcHeapMB()` 以考虑 crossFile 内存：

```typescript
// 当前计算（来自 claude-go/pkg/codeintel/mcp_transport.go）
// default + (fileCount/1000)*per1K + (sourceMB/100)*per100MB

// 针对 C/C++ 仓库的建议补充：
const cppMultiplier = lang === 'cpp' || lang === 'c' ? 1.5 : 1.0;
const crossFileMB = (fileCount / 1000) * 512 * cppMultiplier; // 每 1K C++ 文件 512MB 用于 crossFile
```

具有 21K 文件的 Percona 将获得：`21 * 512 * 1.5 = 16,128 MB` 的额外 crossFile 余量。
