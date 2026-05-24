# 设计：communities 阶段超时与可靠性

## 问题

`communitiesPhase` 使用 `graphology-communities-leiden` 的 `leiden.detailed()` 来检测知识图中的社区。对于大型图（由索引大型仓库产生），这表现出两个严重故障：

1. **不可中断的同步执行**：`leiden.detailed()` 是 CPU 密集型同步代码。带有超时的 `Promise.race()` **无法中断它**，因为 JavaScript 事件循环被阻塞。
2. **在大型图上无限执行**：在具有数十万个节点和数百万条边的图上，Leiden 算法可能无限期或数小时运行。

### 当前损坏的代码

```javascript
// community-processor.js（第 96-106 行）
const LEIDEN_TIMEOUT_MS = 60_000;
details = await Promise.race([
    Promise.resolve(leiden.detailed(graph, { ... })),
    new Promise((_, reject) => setTimeout(() => reject(new Error('Leiden timeout')), LEIDEN_TIMEOUT_MS)),
]);
```

这段代码是**根本损坏的**：`Promise.race` 只影响返回哪个 Promise 的解析。它不会也不能中断 `leiden.detailed()` 的同步执行。

## 影响

- 除非设置了 `GITNEXUS_SKIP_GRAPH_PHASES=1`，否则带有 `--index-only` 的 Percona 索引仍会尝试 communities 阶段
- 该过程永久卡在 100% CPU，无法恢复
- 这会阻塞 CI 流水线和自动索引工作流

## 建议的解决方案

### 方案 A：可终止的工作线程（推荐）

将 Leiden 计算移动到可以强制终止的专用工作线程：

```typescript
// community-processor.ts
import { Worker } from 'worker_threads';

const LEIDEN_TIMEOUT_MS = 120_000;

export async function detectCommunities(graph: Graph): Promise<CommunityResult> {
  return new Promise((resolve, reject) => {
    const worker = new Worker('./community-worker.js', {
      workerData: { graph: serializeGraphForWorker(graph) }
    });
    
    const timeout = setTimeout(() => {
      worker.terminate();
      reject(new Error(`Leiden 算法超过 ${LEIDEN_TIMEOUT_MS}ms 超时`));
    }, LEIDEN_TIMEOUT_MS);
    
    worker.on('message', (result) => {
      clearTimeout(timeout);
      resolve(result);
    });
    
    worker.on('error', (err) => {
      clearTimeout(timeout);
      reject(err);
    });
    
    worker.on('exit', (code) => {
      clearTimeout(timeout);
      if (code !== 0) {
        reject(new Error(`社区工作者以代码 ${code} 退出`));
      }
    });
  });
}
```

**优点**：
- 通过 `worker.terminate()` 真正实现超时强制执行
- 不会阻塞主事件循环
- CPU 密集型工作在单独的核上运行
- 超时到期时清晰的失败路径

**缺点**：
- 需要序列化图以发送到工作者
- 增加工作线程开销
- 需要处理工作者崩溃恢复

### 方案 B：异步 Leiden 实现

用定期让出控制的异步实现替换 `graphology-communities-leiden`：

```typescript
async function leidenAsync(graph, options) {
  const communities = new Map();
  const nodes = Array.from(graph.nodes());
  const BATCH_SIZE = 1000;
  
  // 阶段 1：本地移动（异步批处理）
  let changed = true;
  while (changed) {
    changed = false;
    for (let i = 0; i < nodes.length; i += BATCH_SIZE) {
      const batch = nodes.slice(i, i + BATCH_SIZE);
      for (const node of batch) {
        const bestCommunity = findBestCommunity(node, communities, graph);
        if (communities.get(node) !== bestCommunity) {
          communities.set(node, bestCommunity);
          changed = true;
        }
      }
      // 每批让出控制
      await new Promise(resolve => setImmediate(resolve));
    }
  }
  
  return communities;
}
```

**优点**：
- 原生 async/await 超时支持
- 没有工作线程复杂性
- 可以报告进度

**缺点**：
- 需要从头实现 Leiden 算法
- 存在细微算法差异的风险
- 大量的工程工作

### 方案 C：图采样 + 近似

对于非常大的图，在采样子图上运行社区检测：

```typescript
function detectCommunitiesWithSampling(graph, maxNodes = 100_000) {
  if (graph.nodeCount <= maxNodes) {
    return leiden.detailed(graph, options);
  }
  
  // 使用水库采样或基于度的选择采样节点
  const sampledNodes = sampleNodes(graph, maxNodes);
  const subgraph = graph.subgraph(sampledNodes);
  
  // 在子图上检测社区
  const subCommunities = leiden.detailed(subgraph, options);
  
  // 将非采样节点映射到最近的采样节点社区
  return propagateCommunities(graph, subCommunities);
}
```

**优点**：
- 无论图大小如何，执行时间都有界
- 使用现有的经过验证的 Leiden 实现
- 对于非常大的图，近似质量可接受

**缺点**：
- 近似结果（社区可能不太准确）
- 需要设计采样策略
- 可能遗漏小而重要的社区

### 方案 D：跳过大型图的社区（即时缓解）

当图超过阈值时自动跳过 communities 阶段：

```typescript
const MAX_COMMUNITY_GRAPH_NODES = 200_000;
const MAX_COMMUNITY_GRAPH_EDGES = 1_000_000;

if (graph.nodeCount > MAX_COMMUNITY_GRAPH_NODES || 
    graph.edgeCount > MAX_COMMUNITY_GRAPH_EDGES) {
  logger.warn(`图对于社区检测太大 (${graph.nodeCount} 节点, ${graph.edgeCount} 边). 跳过 communities 阶段.`);
  return { communities: new Map(), stats: { skipped: true } };
}
```

**优点**：
- 即时修复，没有外部依赖
- 可预测的行为
- 安全失败而不是挂起

**缺点**：
- 丢失大型仓库的社区数据
- 不是真正的解决方案

## 推荐方案

**即时**：将**方案 D** 作为故障安全实现。在调用 Leiden 算法之前将阈值检查添加到 `communitiesPhase.execute()`。

**短期**：实现**方案 A（可终止的工作线程）**。这在保留完整算法准确性的同时提供真正的超时强制执行。

**长期**：对于需要社区检测但图太大而无法进行精确计算的仓库，评估**方案 C（图采样）**。

## 方案 A 的实施说明

工作线程方法需要序列化图。考虑：

1. 使用 `graphology` 内置序列化（`graph.export()`）
2. 或将图的邻接表作为紧凑的二进制格式传递
3. 工作者应只返回社区分配（nodeId -> communityId），而不是完整的图

工作者代码示例：

```typescript
// community-worker.ts
import { parentPort, workerData } from 'worker_threads';
import { Graph } from 'graphology';
import { detailed as leidenDetailed } from 'graphology-communities-leiden';

const { adjacencyList, nodeCount } = workerData;
const graph = new Graph();
// ... 从 adjacencyList 重建图

const communities = leidenDetailed(graph, {
  resolution: 1.0,
  randomWalk: true,
});

parentPort?.postMessage({
  communities: Array.from(communities.entries()),
  stats: {
    totalCommunities: new Set(communities.values()).size,
    modularity: /* 计算模块度 */,
  },
});
```
