# 设计：scopeResolution 阶段性能优化

## 实现状态

> Updated: 2026-05-27 | **Status: 已完成**

| 方案 | 状态 | 说明 |
|------|------|------|
| Lookup 结果记忆化 | ✅ 已实现 | `resolve-references.ts` 使用 `LookupResultCache`（96-bit BigInt 复合键，FNV-1a 哈希）+ 命中率统计 |
| MRO 预计算缓存（Set 化） | ✅ 已实现 | `src/core/ingestion/scope-resolution/mro-cache.ts`：`MroCache` 将 MRO 数组转为 `Set<DefId>`，`isAncestor()` O(1) |
| Worker 并行解析引用 | ✅ 已实现 | `resolve-references.ts` 内联 `resolveReferenceSitesParallel()`，100K 站点阈值，greedy balanced partition |
| scope-resolution-worker.ts | ✅ 已实现 | `workers/scope-resolution-worker.ts` 完整 Worker 线程实现，含本地 Lookup 缓存 |
| Async setImmediate 让步 | ✅ 已实现 | `utils/yield-control.ts`；`emit-references.ts` 每 50K 边沿 yield；`run.ts` extract 每 100 文件 yield |
| 流式边沿发射（10K 批次） | ✅ 已实现 | `emit-references.ts` 改为 async，10K 批次 buffer + 50K yield；`emitReferencesToGraph()` 返回 `Promise<EmitStats>` |
| 子阶段进度报告 | ✅ 已实现 | `scope-resolution/pipeline/run.ts` 内 `PhaseMetricsCollector` 追踪 4 子阶段（extract/finalize/resolve/emit）+ syncLog |

---

## 问题

`scopeResolution` 阶段在 21K C++ 文件上表现出**极端 CPU 耗时**与**零进度可见性**：

| 指标 | 实测值 | 目标值 | 差距 |
|------|--------|--------|------|
| 执行时间 | 79+ 分钟（被强制终止） | < 15 分钟 | 缩短 5× |
| 引用站点解析速度 | ~2,300 站点/秒（估算） | > 10,000 站点/秒 | 提升 4× |
| 进度可见性 | 79 分钟绝对静默 | 每 2~5 秒更新 | 全程可观测 |
| 内存占用 | ~26 GB（48 GB 堆下稳定） | < 10 GB | 降低 60% |

### 根因分析

`runScopeResolution()` 执行 10 个同步子阶段，全部阻塞事件循环：

```
1. extractParsedFile()      — 21K 文件提取
2. finalizeScopeModel()     — 构建全局作用域索引
3. preEmitInheritanceEdges() — 遍历引用站点
4. buildMro() + buildExtendsOnlyMro() — 方法解析顺序
5. propagateImportedReturnTypes() — SCC 类型传播
6. resolveReferenceSites()  — ████████████████ 核心瓶颈：500万 × 7步查找
7. emitReceiverBoundCalls() — 边沿发射
8. emitFreeCallFallback()   — 边沿发射
9. emitReferencesViaLookup() — 边沿发射
10. emitImportEdges()       — 边沿发射
```

**步骤 6 `resolveReferenceSites()` 是最大瓶颈**：

- ~500 万引用站点，每个执行 `lookupCore()`
- `lookupCore()` 包含：词法作用域链遍历（O(深度)）→ 类型绑定遍历 → MRO 遍历 → 证据排序
- 每次查找约 0.5~1ms，总计 40+ 分钟

**步骤 4 MRO 构建存在重复计算**：
- 相同类的 MRO 在多次查找中被重复遍历
- 没有缓存机制，每次都是完整的线性扫描

## 核心优化原则

**绝不损失精度**：
- 每个引用站点执行完全相同的 7 步查找逻辑
- 不采样、不跳过引用站点
- 优化手段仅限：并行计算、缓存记忆化、数据结构压缩、异步事件循环让步

## 方案：Worker 并行 + MRO 预缓存 + Lookup 记忆化 + 异步让步

### 1. Lookup 结果记忆化（单线程提速 2×~3×）

`lookupCore()` 的输入是 `(site.scopeChain, site.name, site.kind)`，大量引用站点具有**完全相同的查找上下文**。将查找结果缓存：

```typescript
// scope-resolution/lookup/lookup-cache.ts

interface LookupCacheKey {
  scopeChainHash: number;      // 作用域链的 64 位哈希（FNV-1a）
  nameId: number;              // 符号名称在 StringPool 中的 ID
  kind: ReferenceKind;         // 引用类型枚举
}

class LookupResultCache {
  private cache = new Map<bigint, LookupResult>();
  private hits = 0;
  private misses = 0;

  get(key: LookupCacheKey): LookupResult | undefined {
    const compositeKey = this.combineHash(key.scopeChainHash, key.nameId, key.kind);
    const result = this.cache.get(compositeKey);
    if (result) this.hits++;
    else this.misses++;
    return result;
  }

  set(key: LookupCacheKey, result: LookupResult): void {
    const compositeKey = this.combineHash(key.scopeChainHash, key.nameId, key.kind);
    this.cache.set(compositeKey, result);
  }

  get hitRate(): number {
    return this.hits / (this.hits + this.misses);
  }

  private combineHash(h1: number, h2: number, h3: number): bigint {
    // 将三个 32 位整数打包为一个 96 位 BigInt，避免碰撞
    return (BigInt(h1) << 64n) | (BigInt(h2) << 32n) | BigInt(h3);
  }
}
```

**预期收益**：C++ 代码中，同一头文件被大量源文件包含，导致相同命名空间/类中的符号引用高度重复。缓存命中率预计 **60%~80%**，对应查找时间减少 **50%~70%**。

### 2. MRO 预计算缓存（单次查找提速 30%~50%）

将 MRO 从线性数组预转换为 `Set`，使 `isInMRO()` 从 O(N) 数组扫描变为 O(1) `Set.has()`：

```typescript
// scope-resolution/mro-cache.ts

class MroCache {
  // 预计算：DefId -> 祖先 DefId 的 Set
  private ancestorSets = new Map<DefId, Set<DefId>>();
  // 预计算：DefId -> MRO 数组（冻结后不再修改）
  private mroArrays = new Map<DefId, readonly DefId[]>();

  constructor(mroByDefId: Map<DefId, DefId[]>) {
    for (const [defId, ancestors] of mroByDefId) {
      this.mroArrays.set(defId, Object.freeze(ancestors));
      this.ancestorSets.set(defId, new Set(ancestors));
    }
  }

  isAncestor(defId: DefId, target: DefId): boolean {
    return this.ancestorSets.get(defId)?.has(target) ?? false;
  }

  getMro(defId: DefId): readonly DefId[] | undefined {
    return this.mroArrays.get(defId);
  }
}
```

MRO 查询在 `lookupCore()` 内部被频繁调用（每次查找可能触发数十次 MRO 检查），此优化对单次查找有显著加速。

### 3. Worker 线程并行解析引用（执行时间缩短 3×~5×）

将引用站点按**源文件分区**，分发到 Worker 线程池并行解析。

#### 为何按文件分区保证精度

- 同一文件内的引用站点共享该文件的局部作用域上下文
- 不同文件间的引用解析**互不依赖**（全局符号索引已冻结）
- 按文件分区后，Worker 只需持有该文件的解析结果 + 全局索引快照，无需跨 Worker 通信

#### 实现

```typescript
// scope-resolution/pipeline/parallel-resolver.ts
import { Worker } from 'worker_threads';
import os from 'os';

const WORKER_COUNT = Math.max(1, os.cpus().length - 1);

export async function resolveReferenceSitesParallel(
  referenceSites: ReferenceSite[],
  scopes: ScopeIndexes,
  mroCache: MroCache,
  onProgress: (p: Progress) => void
): Promise<Map<ReferenceSite, LookupResult>> {
  // 按源文件 ID 分组引用站点
  const sitesByFile = groupByFile(referenceSites);
  const fileIds = Array.from(sitesByFile.keys());

  // 序列化全局索引快照（只读，Transferable ArrayBuffer）
  const indexSnapshot = serializeScopeIndexes(scopes);
  const mroSnapshot = serializeMroCache(mroCache);

  const workerPool = new WorkerPool(WORKER_COUNT, './scope-resolution-worker.js');

  const results = await Promise.all(
    fileIds.map((fileId, i) => {
      const sites = sitesByFile.get(fileId)!;
      return workerPool.run('resolveFile', {
        fileId,
        sites: serializeReferenceSites(sites),     // 该文件的引用站点
        indexSnapshot,                              // 全局索引（共享只读）
        mroSnapshot,                                // MRO 缓存（共享只读）
      }).then(fileResult => {
        onProgress({
          phase: 'scopeResolution:resolve',
          percent: Math.round((i / fileIds.length) * 50) + 20, // 20%~70% 区间
          message: `解析引用: ${i}/${fileIds.length} 文件, ${sites.length} 站点`,
        });
        return fileResult;
      });
    })
  );

  workerPool.terminate();

  // 合并所有 Worker 结果（纯 Map 合并，无精度损失）
  const merged = new Map<ReferenceSite, LookupResult>();
  for (const fileResult of results) {
    for (const [siteId, result] of fileResult) {
      merged.set(deserializeSiteId(siteId), result);
    }
  }
  return merged;
}
```

#### Worker 内部实现

```typescript
// scope-resolution/pipeline/scope-resolution-worker.ts
import { parentPort } from 'worker_threads';
import { LookupResultCache } from '../lookup/lookup-cache';

parentPort?.on('message', ({ fileId, sites, indexSnapshot, mroSnapshot }) => {
  const indexes = deserializeScopeIndexes(indexSnapshot);
  const mroCache = deserializeMroCache(mroSnapshot);
  const localCache = new LookupResultCache(); // 每个 Worker 独立的缓存

  const results = new Map<number, LookupResult>();

  for (const site of sites) {
    const cacheKey = { scopeChainHash: site.scopeChainHash, nameId: site.nameId, kind: site.kind };
    let result = localCache.get(cacheKey);

    if (!result) {
      result = lookupCore(site, indexes, mroCache); // 完全相同的查找逻辑
      localCache.set(cacheKey, result);
    }

    results.set(site.id, result);
  }

  parentPort?.postMessage({ results, cacheHitRate: localCache.hitRate });
});
```

### 4. 异步 setImmediate 让步（进度可见性 + 事件循环响应）

即使使用 Worker 并行，主线程在等待 Worker 结果时仍可被阻塞（大量 Promise.all）。在关键循环中插入 `setImmediate` 让步：

```typescript
// scope-resolution/pipeline/run-async.ts

export async function runScopeResolutionAsync(
  input: ScopeResolutionInput,
  provider: LanguageProvider,
  onProgress: (p: Progress) => void
): Promise<ScopeResolutionOutput> {

  // 阶段 1：文件提取（每 100 文件让步一次）
  const parsedFiles: ParsedFile[] = [];
  for (let i = 0; i < input.files.length; i++) {
    parsedFiles.push(extractParsedFile(input.files[i], provider));
    if (i % 100 === 0) {
      await yieldControl();
      onProgress({ phase: 'scopeResolution:extract', percent: (i / input.files.length) * 10 });
    }
  }

  // 阶段 2：finalize（单次让步）
  const finalized = finalizeScopeModel(parsedFiles, provider);
  await yieldControl();
  onProgress({ phase: 'scopeResolution:finalize', percent: 15 });

  // 阶段 3：预计算 MRO 缓存
  const mroCache = new MroCache(provider.buildMro(finalized));
  await yieldControl();
  onProgress({ phase: 'scopeResolution:mro', percent: 18 });

  // 阶段 4：并行解析引用（Worker 池，自带进度回调）
  const referenceIndex = await resolveReferenceSitesParallel(
    finalized.referenceSites,
    finalized.scopes,
    mroCache,
    (p) => onProgress({ ...p, percent: 20 + p.percent }) // 映射到 20%~70%
  );
  await yieldControl();
  onProgress({ phase: 'scopeResolution:emit', percent: 75 });

  // 阶段 5~8：边沿发射（批量让步）
  await emitReceiverBoundCallsAsync(finalized, referenceIndex, onProgress);
  await emitFreeCallFallbackAsync(finalized, referenceIndex, onProgress);
  await emitReferencesViaLookupAsync(finalized, referenceIndex, onProgress);
  await emitImportEdgesAsync(finalized, onProgress);

  return { referenceIndex, stats: computeStats() };
}

function yieldControl(): Promise<void> {
  return new Promise(resolve => setImmediate(resolve));
}
```

### 5. 发射阶段内存优化：流式边沿输出

边沿发射阶段（emitReceiverBoundCalls、emitFreeCallFallback、emitReferencesViaLookup）当前将所有边沿累积在数组中后一次性写入图。改为**流式输出**：

```typescript
// 当前：累积所有边沿后一次性写入
const edges: Edge[] = [];
for (const ref of references) {
  edges.push(...resolveEdges(ref));
}
graph.addEdges(edges); // 一次写入，但 edges 数组占用大量内存

// 优化：每 10,000 条边沿流式写入
const BATCH_SIZE = 10_000;
let batch: Edge[] = [];
for (const ref of references) {
  batch.push(...resolveEdges(ref));
  if (batch.length >= BATCH_SIZE) {
    graph.addEdges(batch);
    batch = []; // 释放引用，允许 GC
  }
}
if (batch.length > 0) graph.addEdges(batch);
```

## 预期收益汇总

| 优化项 | 目标提速 | 精度影响 |
|--------|---------|---------|
| Lookup 记忆化 | 2×~3×（单线程） | 零损失，完全相同的查找逻辑 |
| MRO 预计算缓存 | 1.3×~1.5×（单线程） | 零损失，只是数据结构转换 |
| Worker 并行（按文件分区） | 3×~5×（多核） | 零损失，无共享可变状态 |
| 流式边沿发射 | 内存降低 30%~50% | 零损失，只是输出节奏调整 |
| 异步让步 | 无直接提速，但可观测 | 零损失，<1% 开销 |

**综合预期**：scopeResolution 从 79+ 分钟降至 **< 15 分钟**（8 核 CPU），内存从 ~26 GB 降至 **< 10 GB**。

## 实施顺序

1. **阶段 1**：实现 `MroCache`（改动最小，立即可测单线程收益）
2. **阶段 2**：实现 `LookupResultCache`，在现有同步流程中接入，测量命中率
3. **阶段 3**：将 `runScopeResolution` 改为异步，插入 `setImmediate` 让步点
4. **阶段 4**：实现 Worker 并行解析（依赖阶段 3 的异步化）
5. **阶段 5**：边沿发射阶段改为流式输出
