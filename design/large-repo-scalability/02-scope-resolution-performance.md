# 设计：scopeResolution 阶段性能优化

## 问题

对于具有 ~21K 文件的 C/C++ 仓库，`scopeResolution` 阶段表现出病态的性能特征：

- **79 分钟的纯 CPU 计算**，零日志输出
- **没有进度可见性** —— 生产模式在完成后才记录日志
- **同步的单片执行** —— 所有子阶段在单个事件循环块中运行
- 内存稳定在 ~26 GB（使用 48 GB 堆），因此这是 CPU 受限，而不是内存受限

该阶段在总共 118 分钟后被终止，因为它似乎已挂起。

## 根本原因分析

`scope-resolution/pipeline/run.js` 中的 `runScopeResolution()` 执行以下同步步骤：

1. `extractParsedFile()` —— 文件提取（可并行化，产生警告）
2. `finalizeScopeModel()` —— 构建工作区范围的索引
3. `preEmitInheritanceEdges()` —— 遍历所有引用站点
4. `buildMro()` + `buildExtendsOnlyMro()` —— 方法解析顺序
5. `propagateImportedReturnTypes()` —— SCC 有序的跨文件类型传播
6. `resolveReferenceSites()` —— **瓶颈**：数百万次 7 步查找
7. `emitReceiverBoundCalls()` —— 接收方绑定调用的边沿发射
8. `emitFreeCallFallback()` —— 自由调用的边沿发射
9. `emitReferencesViaLookup()` —— 引用的边沿发射
10. `emitImportEdges()` —— 导入的边沿发射

步骤 6-9 最昂贵。`resolveReferenceSites()` 遍历 `scopes.referenceSites`（可能数百万个站点），并对每个执行 `lookupCore()`，其中包括：
- 词法作用域链遍历（每次查找 O(深度)）
- 类型绑定 / MRO 遍历
- 证据组合和排序

使用产生 ~5M 引用站点的 21K C++ 文件，每次查找约 0.5ms，仅此一项就是 ~40+ 分钟。随后的发射阶段再次遍历所有已解析的引用。

## 建议的解决方案

### 方案 A：按文件流式作用域解析（推荐）

不是在单个单片遍历中处理所有文件，而是以批次形式将文件流式传输到流水线：

```typescript
// 在 scope-resolution/pipeline/phase.ts 中
const BATCH_SIZE = 500;
const fileBatches = chunk(files, BATCH_SIZE);

for (const batch of fileBatches) {
  // 步骤 1：提取批次
  const parsedFiles = batch.map(f => extractParsedFile(...));
  
  // 步骤 2：完成批次作用域模型
  const batchIndexes = finalizeScopeModel(parsedFiles, ...);
  
  // 步骤 3：解析批次引用
  const batchRefs = resolveReferenceSites(batchIndexes, ...);
  
  // 步骤 4：立即发射边沿
  emitReferencesViaLookup(graph, batchIndexes, batchRefs, ...);
  emitImportEdges(graph, batchIndexes, ...);
  
  // 步骤 5：清除批次数据以释放内存
  parsedFiles.length = 0;
  batchIndexes.bindings.clear();
  
  onProgress({
    phase: 'scopeResolution',
    percent: Math.round((processedFiles / totalFiles) * 100),
    message: `作用域解析: ${processedFiles}/${totalFiles} 文件`,
  });
}
```

**挑战**：
- 跨文件引用（导入、类型绑定）需要两遍处理：
  - 第 1 遍：为所有文件构建符号索引（可以分批）
  - 第 2 遍：使用完整索引解析跨文件引用

**两遍实现**：

```typescript
// 第 1 遍：构建索引（分批，流式）
const globalIndex = new StreamingSymbolIndex();
for (const batch of fileBatches) {
  const parsed = extractParsedFile(batch);
  const indexes = finalizeScopeModel(parsed);
  await globalIndex.merge(indexes);
}

// 第 2 遍：解析引用（分批，流式）
for (const batch of fileBatches) {
  const parsed = extractParsedFile(batch);
  const indexes = finalizeScopeModel(parsed);
  const refs = resolveReferenceSites(indexes, { globalIndex });
  emitReferencesViaLookup(graph, indexes, refs, ...);
}
```

**优点**：
- 内存受批次大小限制
- 自然的进度报告
- 如果中断，可以从检查点恢复

**缺点**：
- 需要两遍处理所有文件（提取+完成两次，或缓存解析的文件）
- 更复杂的编排

### 方案 B：同步阶段中的异步让步点

在同步循环中添加 `await` 让步点，以允许事件循环处理进度回调：

```typescript
// 在 resolve-references.ts 中
export async function resolveReferenceSitesAsync(input) {
  const { scopes } = input;
  const BATCH_SIZE = 10_000;
  
  for (let i = 0; i < scopes.referenceSites.length; i += BATCH_SIZE) {
    const batch = scopes.referenceSites.slice(i, i + BATCH_SIZE);
    for (const site of batch) {
      const resolutions = lookupForSite(site, ...);
      // ... 处理解析 ...
    }
    
    // 每批向事件循环让步
    await new Promise(resolve => setImmediate(resolve));
    
    if (onProgress) {
      onProgress({
        phase: 'scopeResolution:resolve',
        percent: Math.round((i / scopes.referenceSites.length) * 100),
      });
    }
  }
}
```

**优点**：
- 算法更改最小
- 立即的进度可见性
- 防止事件循环阻塞

**缺点**：
- 不减少内存使用
- 不减少总 CPU 时间
- 可能由于让步开销而稍微降低执行速度

### 方案 C：引用解析的工作线程池

将 `resolveReferenceSites()` 和发射阶段移动到工作线程，按源文件分区引用站点：

```typescript
// 主线程
const workerPool = new WorkerPool(os.cpus().length - 1);
const fileGroups = partitionByFile(scopes.referenceSites);

const results = await Promise.all(
  fileGroups.map(group => 
    workerPool.run('resolveReferences', { 
      sites: group, 
      registrySnapshot: serializeRegistries(classRegistry, methodRegistry, fieldRegistry)
    })
  )
);

// 将结果合并回主线程
for (const result of results) {
  emitReferencesViaLookup(graph, scopes, result.referenceIndex, nodeLookup);
}
```

**优点**：
- 并行化 CPU 密集型工作
- 随 CPU 核心扩展
- 主线程保持响应

**缺点**：
- 需要向工作线程序列化/反序列化大型注册表数据
- 复杂的错误处理
- 如果每个工作线程都加载完整的注册表，可能会超出内存

### 方案 D：查找记忆化和索引优化

优化 `lookupCore()` 性能：

1. **记忆化作用域链查找**：在 trie 或哈希映射中缓存 `scopeChain.get(name)` 结果
2. **预计算 MRO 祖先集**：不是每次查找都遍历 MRO，而是将 `ancestors(defId)` 预计算为 `Set`
3. **批量排序候选**：使用更快的排序算法或提前终止排序

```typescript
// 预计算的 MRO 缓存
const mroCache = new Map<DefId, Set<DefId>>();
for (const [defId, ancestors] of mroByDefId) {
  mroCache.set(defId, new Set(ancestors));
}

// 在 lookupCore 中，使用 Set.has() 而不是数组迭代
function isInMRO(defId: DefId, target: DefId): boolean {
  return mroCache.get(defId)?.has(target) ?? false;
}
```

**优点**：
- 纯粹的算法改进
- 没有架构更改
- 使所有仓库规模受益

**缺点**：
- 需要分析以识别实际的热点路径
- 可能会增加缓存的内存

## 推荐方案

首先将**方案 B（异步让步点）**作为可观测性的即时修复，然后**方案 A（按文件流式处理）**作为中期解决方案。

**即时（B）**：将 `runScopeResolution()` 转换为异步，每 10K 引用站点设置 `setImmediate` 让步点。为每个子阶段添加细粒度的进度回调。

**中期（A）**：重构为两遍流式批处理。第一遍构建全局符号索引；第二遍分批解析引用并立即发射边沿。

## 可观测性要求

每个子阶段必须记录其时间和吞吐量：

```
[scope-resolution] 阶段 1/6: extractParsedFile — 21,032 文件用时 2,847s (7.4 文件/s)
[scope-resolution] 阶段 2/6: finalizeScopeModel — 1,245,678 作用域用时 184s
[scope-resolution] 阶段 3/6: resolveReferenceSites — 5,432,109 站点用时 2,341s (2,320 站点/s)
[scope-resolution] 阶段 4/6: emitReceiverBoundCalls — 890,123 边沿用时 67s
[scope-resolution] 阶段 5/6: emitFreeCallFallback — 234,567 边沿用时 23s
[scope-resolution] 阶段 6/6: emitReferencesViaLookup — 3,456,789 边沿用时 456s
```

这些数据将实现数据驱动的优化决策。
