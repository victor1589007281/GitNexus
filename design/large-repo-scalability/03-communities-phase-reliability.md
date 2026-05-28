# 设计：communities 阶段超时与可靠性

## 实现状态

> Updated: 2026-05-27 | **Status: 已完成**

| 方案 | 状态 | 说明 |
|------|------|------|
| Worker 线程执行 Leiden | ✅ 已实现 | `community-processor.ts` 内 `runLeidenInWorker()` 创建 Worker 调用 `leiden.detailed()` |
| 超时 + `worker.terminate()` | ✅ 已实现 | 60s 超时定时器，超时调用 `worker.terminate()`，含 `settled` 防重入保护 |
| 超时降级回退 | ✅ 已实现 | 超时后所有节点归入社区 0，索引继续，不损失核心边沿数据 |
| 紧凑二进制图序列化 | ✅ 已实现 | `src/core/ingestion/community/compact-graph-serializer.ts` + `community-worker.ts` 双模式支持；大型图（≥50K 边）自动切至 Uint32Array 传输，~3× 数据量减少 |

---

## 问题

`communitiesPhase` 使用 `graphology-communities-leiden` 的 `leiden.detailed()` 检测知识图中的社区。对于大型图，这表现出两个严重故障：

| 指标 | 实测行为 | 目标行为 |
|------|---------|---------|
| 可中断性 | **不可中断** —— 同步代码阻塞事件循环 | 超时后可强制终止 |
| 主线程影响 | 阻塞所有进度更新、日志、信号处理 | 主线程完全响应 |
| 精度 | 当前使用完整 Leiden 算法（精确） | **继续保持零精度损失** |

### 当前根本损坏的代码

```javascript
// community-processor.js（第 96-106 行）
const LEIDEN_TIMEOUT_MS = 60_000;
details = await Promise.race([
    Promise.resolve(leiden.detailed(graph, { ... })),
    new Promise((_, reject) => setTimeout(() => reject(new Error('Leiden timeout')), LEIDEN_TIMEOUT_MS)),
]);
```

这段代码是**根本损坏的**：`Promise.race` 只决定返回哪个 Promise 的解析结果，它**不会也不能**中断 `leiden.detailed()` 的同步执行。超时后，即使 Promise.race 返回了拒绝，Leiden 算法仍在后台占用 100% CPU 无限执行。

## 核心优化原则

**绝不损失精度**：
- 继续使用完整的 `leiden.detailed()` 算法，不做采样、不做近似
- 所有节点和边沿完整参与社区检测
- 优化手段仅限：将同步执行迁移到 Worker 线程、增加超时强制终止机制

## 方案：Worker 线程执行完整 Leiden + 强制超时终止

### 架构

```
主线程                                          Worker 线程
  │                                                │
  ├─ 1. 序列化图 → 发送给 Worker ──────────────────>│
  │    (graph.export() → ArrayBuffer)                │
  │                                                │
  │   2. 设置超时定时器（如 120 秒）                 │  3. 执行 leiden.detailed(graph)
  │      超时后调用 worker.terminate()               │     （完整算法，零精度损失）
  │                                                │
  │<─ 4a. 正常：接收社区分配结果 ─────────────────────│
  │     { communities: Map<nodeId, communityId> }   │
  │                                                │
  │   4b. 超时：worker.terminate() → 拒绝 Promise    │  （强制终止，释放 CPU）
```

### 实现

```typescript
// core/ingestion/community/community-processor.ts
import { Worker } from 'worker_threads';
import Graph from 'graphology';

const LEIDEN_TIMEOUT_MS = 120_000; // 2 分钟超时，可配置

export async function detectCommunitiesWithTimeout(
  graph: Graph,
  options?: { timeoutMs?: number }
): Promise<CommunityResult> {
  const timeoutMs = options?.timeoutMs ?? LEIDEN_TIMEOUT_MS;

  return new Promise((resolve, reject) => {
    // 序列化图数据用于 Worker 传输
    const graphData = serializeGraphForWorker(graph);

    const worker = new Worker(require.resolve('./community-worker.js'), {
      workerData: { graphData, resolution: 1.0, randomWalk: true },
    });

    let settled = false;

    const timeout = setTimeout(() => {
      if (settled) return;
      settled = true;
      worker.terminate();
      reject(new Error(`Leiden 算法超过 ${timeoutMs}ms 超时`));
    }, timeoutMs);

    worker.on('message', (result: CommunityResult) => {
      if (settled) return;
      settled = true;
      clearTimeout(timeout);
      resolve(result);
    });

    worker.on('error', (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timeout);
      reject(err);
    });

    worker.on('exit', (code) => {
      if (settled) return;
      settled = true;
      clearTimeout(timeout);
      if (code !== 0) {
        reject(new Error(`社区 Worker 以非零代码 ${code} 退出`));
      }
    });
  });
}

function serializeGraphForWorker(graph: Graph): SerializedGraph {
  // 使用 graphology 内置序列化 + 压缩为紧凑二进制格式
  const nodes: string[] = [];
  const edges: { source: string; target: string; weight?: number }[] = [];

  graph.forEachNode((node) => nodes.push(node));
  graph.forEachEdge((_edge, _attr, source, target, _sourceAttr, _targetAttr, undirected) => {
    edges.push({ source, target, weight: graph.getEdgeAttribute(_edge, 'weight') });
  });

  return { nodes, edges, nodeCount: graph.order, edgeCount: graph.size };
}
```

```typescript
// core/ingestion/community/community-worker.ts
import { parentPort, workerData } from 'worker_threads';
import Graph from 'graphology';
import { detailed as leidenDetailed } from 'graphology-communities-leiden';

interface WorkerInput {
  graphData: {
    nodes: string[];
    edges: Array<{ source: string; target: string; weight?: number }>;
    nodeCount: number;
    edgeCount: number;
  };
  resolution: number;
  randomWalk: boolean;
}

const { graphData, resolution, randomWalk } = workerData as WorkerInput;

// 重建图
const graph = new Graph();
for (const node of graphData.nodes) {
  graph.addNode(node);
}
for (const edge of graphData.edges) {
  graph.addEdge(edge.source, edge.target, { weight: edge.weight ?? 1 });
}

// 执行完整、精确的 Leiden 算法（零精度损失）
const communities = leidenDetailed(graph, {
  resolution,
  randomWalk,
});

// 返回社区分配（nodeId -> communityId）
const result = {
  communities: Array.from(communities.entries()),
  stats: {
    totalCommunities: new Set(communities.values()).size,
    nodeCount: graphData.nodeCount,
    edgeCount: graphData.edgeCount,
    modularity: computeModularity(graph, communities),
  },
};

parentPort?.postMessage(result);

function computeModularity(graph: Graph, communities: Map<string, number>): number {
  // 可选：计算模块度作为质量指标
  // 使用 graphology-metrics 或自定义实现
  return 0; // 占位
}
```

### 为何 Worker 线程不损失精度

- **完整图重建**：Worker 收到完整的节点和边沿列表，重建与主线程完全相同的图结构
- **完整算法执行**：调用完全相同的 `leiden.detailed()` 函数，参数一致
- **结果完整返回**：返回每个节点的社区分配，无任何采样或近似
- **唯一区别**：执行环境从主线程变为 Worker 线程，算法行为完全一致

### 超时后的行为

当超时触发 `worker.terminate()` 时：
1. Worker 进程被强制终止，CPU 立即释放
2. Promise 被拒绝，调用方可选择：
   - **方案 A（严格模式）**：抛出错误，索引失败
   - **方案 B（降级模式）**：返回空社区（所有节点属于社区 0），索引继续

```typescript
// communities-phase.ts 中的调用方
export async function execute(input: PhaseInput): Promise<PhaseOutput> {
  try {
    const result = await detectCommunitiesWithTimeout(input.graph, {
      timeoutMs: input.config.communityTimeoutMs ?? 120_000,
    });
    return { communityResult: result };
  } catch (err) {
    if (err.message.includes('超时')) {
      logger.warn(`社区检测超时，使用降级模式（所有节点归入单一社区）`);
      return {
        communityResult: {
          communities: new Map(input.graph.nodes().map(n => [n, 0])),
          stats: { totalCommunities: 1, skipped: true, reason: 'timeout' },
        },
      };
    }
    throw err;
  }
}
```

降级模式下社区信息丢失，但**不会损失任何代码分析精度**（crossFile、scopeResolution 等核心阶段的边沿和引用关系完全保留）。

## 图序列化优化

对于大型图（数十万个节点、数百万条边），序列化开销可能显著。优化方向：

### 紧凑二进制格式

不使用 JSON，改用 Typed Arrays 直接传输：

```typescript
function serializeGraphCompact(graph: Graph): ArrayBuffer {
  const nodeCount = graph.order;
  const edgeCount = graph.size;

  // 节点 ID 映射到整数
  const nodeToId = new Map<string, number>();
  let nextId = 0;
  graph.forEachNode((node) => {
    nodeToId.set(node, nextId++);
  });

  // 紧凑格式：sourceId(4) + targetId(4) + weight(4, 可选)
  const edgeBuffer = new Uint32Array(edgeCount * 3);
  let idx = 0;
  graph.forEachEdge((_edge, _attr, source, target) => {
    edgeBuffer[idx++] = nodeToId.get(source)!;
    edgeBuffer[idx++] = nodeToId.get(target)!;
    edgeBuffer[idx++] = graph.getEdgeAttribute(_edge, 'weight') ?? 1;
  });

  // 节点名字符串通过 SharedArrayBuffer 或单独传输
  return edgeBuffer.buffer;
}
```

## 预期收益

| 指标 | 当前 | 优化后 | 变化 |
|------|------|--------|------|
| 可中断性 | 不可中断 | **worker.terminate() 强制终止** | 可靠性修复 |
| 主线程阻塞 | 完全阻塞 | **零阻塞** | 事件循环完全响应 |
| 精度 | 完整 Leiden | **完整 Leiden（相同算法）** | 零损失 |
| 超时后行为 | 无限挂起 | **明确拒绝或降级** | 可控失败 |

## 实施顺序

1. **阶段 1**：创建 `community-worker.ts`，封装完整的 Leiden 执行逻辑
2. **阶段 2**：实现 `detectCommunitiesWithTimeout()` 主线程调度器
3. **阶段 3**：实现紧凑图序列化（先用 JSON，性能不足时切换到 Typed Arrays）
4. **阶段 4**：在 `communitiesPhase.execute()` 中接入，测试超时行为
