# 设计：同步阶段的进度报告

## 问题

多个流水线阶段（`scopeResolution`、`communities`、`crossFile`）执行长时间运行的同步计算，阻塞 JavaScript 事件循环。这导致两个严重问题：

| 问题 | 实测行为 | 目标行为 |
|------|---------|---------|
| 进度条冻结 | 79 分钟停留在同一百分比 | 每 2~5 秒更新一次 |
| 日志静默 | 零日志输出，无法区分缓慢 vs 挂起 | 每个子阶段开始/结束都记录 |
| 信号不可处理 | 无法响应 SIGTERM、SIGINT | 可优雅终止 |

### 根因

JavaScript 单线程事件循环意味着同步代码无法：
- 处理 `setTimeout`/`setInterval` 回调以更新进度
- 写入 stdout/stderr 进行日志记录
- 处理传入的信号或消息

## 核心优化原则

**绝不损失精度**：
- 进度报告不改变任何计算结果
- 只是将同步循环重构为异步循环，插入 `setImmediate` 让步点
- 让步点的唯一作用是释放事件循环，让进度回调和日志有机会执行

## 方案：定期 setImmediate 让步（最小侵入、零精度损失）

### 设计

在同步循环中定期执行 `await new Promise(r => setImmediate(r))`，使事件循环有机会处理：
- 进度回调（`onProgress`）
- 日志输出
- 信号处理（SIGTERM、SIGINT）

### 实现：通用让步工具

```typescript
// core/ingestion/utils/yield-control.ts

let yieldCounter = 0;

/**
 * 向事件循环让步控制，允许进度更新和日志输出。
 * 开销极小（通常 < 1ms），对总执行时间影响可忽略。
 */
export function yieldControl(): Promise<void> {
  return new Promise(resolve => setImmediate(resolve));
}

/**
 * 每 N 次调用执行一次实际让步，用于极高频循环。
 */
export function yieldEvery(n: number): Promise<void> | undefined {
  yieldCounter++;
  if (yieldCounter % n === 0) {
    return yieldControl();
  }
  return undefined;
}
```

### 实现：scopeResolution 阶段异步化

```typescript
// scope-resolution/pipeline/run-async.ts

export async function runScopeResolutionAsync(
  input: ScopeResolutionInput,
  provider: LanguageProvider,
  onProgress?: (progress: Progress) => void
): Promise<ScopeResolutionOutput> {
  const startTime = Date.now();

  // 阶段 1：文件提取
  syncLog('scopeResolution', '开始文件提取');
  const extractStart = Date.now();
  const parsedFiles: ParsedFile[] = [];
  for (let i = 0; i < input.files.length; i++) {
    parsedFiles.push(extractParsedFile(input.files[i], provider));
    if (i % 100 === 0 && onProgress) {
      await yieldControl();
      onProgress({
        phase: 'scopeResolution:extract',
        percent: (i / input.files.length) * 10,
        message: `提取文件: ${i}/${input.files.length}`,
      });
    }
  }
  syncLog('scopeResolution', `文件提取完成: ${parsedFiles.length} 文件, 耗时 ${Date.now() - extractStart}ms`);

  // 阶段 2：finalizeScopeModel
  syncLog('scopeResolution', '开始 finalizeScopeModel');
  const finalizeStart = Date.now();
  const finalized = finalizeScopeModel(parsedFiles, provider);
  await yieldControl();
  syncLog('scopeResolution', `finalizeScopeModel 完成: ${finalized.scopes.size} 作用域, 耗时 ${Date.now() - finalizeStart}ms`);
  onProgress?.({ phase: 'scopeResolution:finalize', percent: 15 });

  // 阶段 3：MRO 构建
  syncLog('scopeResolution', '开始构建 MRO');
  const mroStart = Date.now();
  const mroByClassDefId = provider.buildMro(finalized);
  await yieldControl();
  syncLog('scopeResolution', `MRO 构建完成: ${mroByClassDefId.size} 类, 耗时 ${Date.now() - mroStart}ms`);
  onProgress?.({ phase: 'scopeResolution:mro', percent: 18 });

  // 阶段 4：解析引用站点（核心瓶颈）
  syncLog('scopeResolution', `开始 resolveReferenceSites (${finalized.referenceSites.length} 站点)`);
  const resolveStart = Date.now();
  const BATCH_SIZE = 10_000;
  const resolved = new Map<ReferenceSite, LookupResult>();

  for (let i = 0; i < finalized.referenceSites.length; i += BATCH_SIZE) {
    const batch = finalized.referenceSites.slice(i, i + BATCH_SIZE);
    for (const site of batch) {
      resolved.set(site, lookupForSite(site, finalized.scopes, mroByClassDefId));
    }

    // 每 10,000 站点让步一次
    await yieldControl();
    if (onProgress) {
      const elapsed = Date.now() - resolveStart;
      const rate = i / (elapsed / 1000);
      onProgress({
        phase: 'scopeResolution:resolve',
        percent: 20 + (i / finalized.referenceSites.length) * 50,
        message: `解析引用: ${i}/${finalized.referenceSites.length} 站点, ${rate.toFixed(0)} 站点/秒`,
      });
    }
  }

  const resolveElapsed = Date.now() - resolveStart;
  syncLog('scopeResolution', `resolveReferenceSites 完成: ${resolved.size} 结果, 耗时 ${resolveElapsed}ms (${(resolved.size / (resolveElapsed / 1000)).toFixed(0)} 站点/秒)`);
  onProgress?.({ phase: 'scopeResolution:resolve', percent: 70 });

  // 阶段 5~8：边沿发射（批量让步）
  await emitWithProgress(finalized, resolved, onProgress);

  const totalElapsed = Date.now() - startTime;
  syncLog('scopeResolution', `scopeResolution 总耗时: ${totalElapsed}ms`);

  return { referenceIndex: { bySourceScope: resolved }, stats: { totalTimeMs: totalElapsed } };
}
```

### 实现：crossFile 阶段进度报告

```typescript
// pipeline-phases/cross-file-parallel.ts（Worker 并行版本）

export async function runCrossFileParallel(
  files: ScannedFile[],
  symbolIndex: CompactSymbolIndex,
  onProgress: (p: Progress) => void
): Promise<CompactEdgeStore> {
  const workerPool = new WorkerPool(WORKER_COUNT, './cross-file-worker.js');
  const batches = chunk(files, BATCH_SIZE);

  for (let i = 0; i < batches.length; i++) {
    const batch = batches[i];
    // ... 发送批次到 Worker ...

    // 主线程在等待 Worker 时定期更新进度
    const progressInterval = setInterval(() => {
      onProgress({
        phase: 'crossFile',
        percent: Math.round((i / batches.length) * 100),
        message: `跨文件解析批次 ${i + 1}/${batches.length} 处理中...`,
      });
    }, 2000);

    await workerPool.run('resolveBatch', { files: batch, ... });
    clearInterval(progressInterval);

    onProgress({
      phase: 'crossFile',
      percent: Math.round(((i + 1) / batches.length) * 100),
      message: `跨文件解析完成: ${Math.min((i + 1) * BATCH_SIZE, files.length)}/${files.length}`,
    });
  }

  workerPool.terminate();
  // ...
}
```

### 同步日志记录器（立即可观测性）

在重构为异步前，先部署同步日志记录器作为立即修复：

```typescript
// core/ingestion/utils/sync-logger.ts
import fs from 'fs';
import path from 'path';

let syncLogFd: number | null = null;

export function initSyncLogger(logDir: string): void {
  const logPath = path.join(logDir, 'sync-phase.log');
  syncLogFd = fs.openSync(logPath, 'a');
}

export function syncLog(phase: string, message: string): void {
  if (syncLogFd === null) return;
  const entry = JSON.stringify({
    time: new Date().toISOString(),
    phase,
    message,
  }) + '\n';
  fs.writeSync(syncLogFd, entry);
}

export function closeSyncLogger(): void {
  if (syncLogFd !== null) {
    fs.closeSync(syncLogFd);
    syncLogFd = null;
  }
}
```

同步日志使用 `fs.writeSync` 绕过事件循环，在同步代码中也能立即写入磁盘。这是**零架构改动**的即时修复。

## 子阶段耗时统计

每个子阶段记录开始时间、结束时间、吞吐量，用于后续数据驱动的优化决策：

```
[scope-resolution] 阶段 1/6: extractParsedFile — 21,032 文件用时 2,847s (7.4 文件/s)
[scope-resolution] 阶段 2/6: finalizeScopeModel — 1,245,678 作用域用时 184s
[scope-resolution] 阶段 3/6: resolveReferenceSites — 5,432,109 站点用时 2,341s (2,320 站点/秒)
[scope-resolution] 阶段 4/6: emitReceiverBoundCalls — 890,123 边沿用时 67s
[scope-resolution] 阶段 5/6: emitFreeCallFallback — 234,567 边沿用时 23s
[scope-resolution] 阶段 6/6: emitReferencesViaLookup — 3,456,789 边沿用时 456s
[scope-resolution] 总计: 5,898s
```

这些数据将在每次索引后自动汇总到日志文件，用于识别新的瓶颈。

## 让步开销评估

| 场景 | 让步频率 | 单次让步耗时 | 总开销占比 |
|------|---------|-------------|-----------|
| 500 万引用站点 | 每 10,000 次 | ~0.5ms | ~0.25% |
| 2.1 万文件提取 | 每 100 文件 | ~0.5ms | ~0.05% |
| 发射边沿 | 每 10,000 条 | ~0.5ms | ~0.1% |

让步开销对总执行时间影响 **< 1%**，但带来的可观测性和可控性收益巨大。

## 实施顺序

1. **立即（2 小时）**：部署 `syncLog` 同步日志记录器到 `runScopeResolution` 和 `crossFile` 阶段
2. **短期（1 天）**：将 `runScopeResolution` 转换为异步，每 10K 引用站点插入 `yieldControl()`
3. **中期（3 天）**：为所有长时间运行的同步阶段（`crossFile`、`communities`）添加异步让步
4. **持续**：在每个子阶段添加计时和吞吐量统计
