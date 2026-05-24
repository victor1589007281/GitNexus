# 设计：同步阶段的进度报告

## 问题

多个流水线阶段（`scopeResolution`、`communities`、`crossFile`）执行长时间运行的同步计算，阻塞 JavaScript 事件循环。这导致两个用户体验问题：

1. **没有进度更新**：进度条在最后一个报告的百分比处冻结数十分钟
2. **没有日志输出**：生产模式在同步执行期间不产生日志，无法区分缓慢进度和挂起

### 观察到的行为

在 Percona 索引期间：
- `scopeResolution` 文件提取在 39 分钟内产生日志
- 之后，**79 分钟的绝对静默** —— 没有进度条更新，没有日志，没有心跳
- 唯一可观察到的信号是 `top` 中的 100% CPU 使用率

## 根本原因

JavaScript 的单线程事件循环意味着同步代码无法：
- 处理 `setTimeout`/`setInterval` 回调以进行进度更新
- 写入 stdout/stderr 以进行日志记录
- 处理传入的信号或消息

`scopeResolution` 阶段完全同步执行：

```typescript
// 在 scope-resolution/pipeline/run.js 中
export function runScopeResolution(input, provider) {
    // 所有这些都是同步的：
    const parsedFiles = files.map(f => extractParsedFile(...));
    const finalized = finalizeScopeModel(parsedFiles, ...);
    const mroByClassDefId = provider.buildMro(...);
    const indexes = { ...finalized, methodDispatch: ... };
    const { referenceIndex } = resolveReferenceSites({ scopes: indexes, ... });
    emitReceiverBoundCalls(...);
    emitFreeCallFallback(...);
    emitReferencesViaLookup(...);
    emitImportEdges(...);
    return stats;
}
```

## 建议的解决方案

### 方案 A：定期 setImmediate 让步（推荐）

重构同步循环以定期使用 `setImmediate` 让出控制：

```typescript
async function runScopeResolutionAsync(input, provider, onProgress) {
    const parsedFiles = [];
    for (let i = 0; i < input.files.length; i++) {
        parsedFiles.push(extractParsedFile(input.files[i], ...));
        if (i % 100 === 0) {
            await yieldControl();
            onProgress({ phase: 'scopeResolution:extract', percent: (i / input.files.length) * 10 });
        }
    }
    
    const finalized = finalizeScopeModel(parsedFiles, ...);
    await yieldControl();
    onProgress({ phase: 'scopeResolution:finalize', percent: 15 });
    
    // 带让步的 resolveReferenceSites
    const referenceSites = finalized.referenceSites;
    const resolved = new Map();
    for (let i = 0; i < referenceSites.length; i++) {
        const site = referenceSites[i];
        resolved.set(site, lookupForSite(site, ...));
        if (i % 10_000 === 0) {
            await yieldControl();
            onProgress({ 
                phase: 'scopeResolution:resolve', 
                percent: 20 + (i / referenceSites.length) * 50 
            });
        }
    }
    
    // ... 发射阶段带类似让步 ...
}

function yieldControl(): Promise<void> {
    return new Promise(resolve => setImmediate(resolve));
}
```

**优点**：
- 最小的架构更改
- 立即的进度可见性
- 允许日志记录和信号处理
- 可以增量应用于每个子阶段

**缺点**：
- 让步的轻微开销（通常 <1%）
- 需要将同步函数转换为异步
- 需要确保没有代码依赖于同步执行

### 方案 B：工作线程进度消息

将同步计算移动到发布进度消息的工作线程：

```typescript
// 主线程
const worker = new Worker('./scope-resolution-worker.js');
worker.postMessage({ files, provider, repoPath });

worker.on('message', (msg) => {
    if (msg.type === 'progress') {
        onProgress(msg.phase, msg.percent, msg.message);
    } else if (msg.type === 'complete') {
        resolve(msg.result);
    }
});

// 工作线程
parentPort.on('message', async (input) => {
    const result = await runScopeResolution(input, (progress) => {
        parentPort.postMessage({ type: 'progress', ...progress });
    });
    parentPort.postMessage({ type: 'complete', result });
});
```

**优点**：
- 真正的并行 —— 根本不会阻塞主线程
- 进度消息在工作线程架构中是自然的
- 主线程保持完全响应

**缺点**：
- 需要序列化图数据到工作线程
- 跨线程边界的复杂错误处理
- 比方案 A 更多的工程工作

### 方案 C：同步代码中的流式日志记录器

使用绕过事件循环的同步日志记录器：

```typescript
import fs from 'fs';

class SyncLogger {
    private fd: number;
    
    constructor(path: string) {
        this.fd = fs.openSync(path, 'a');
    }
    
    log(message: string): void {
        const line = JSON.stringify({ time: Date.now(), msg: message }) + '\n';
        fs.writeSync(this.fd, line);
    }
    
    close(): void {
        fs.closeSync(this.fd);
    }
}
```

**优点**：
- 在同步代码中工作而不需要让步
- 对算法代码的更改最小
- 立即提供可观测性

**缺点**：
- 不能解决进度条冻结
- 同步 I/O 可能会减慢计算速度
- 只解决日志记录，不解决一般事件循环阻塞

### 方案 D：子阶段分解

将 `scopeResolution` 分解为多个流水线阶段，每个阶段都有自己的进度报告：

```typescript
const scopeResolutionPhases = [
    { name: 'scopeExtract', deps: ['parse'], execute: extractScopeFiles },
    { name: 'scopeFinalize', deps: ['scopeExtract'], execute: finalizeScopes },
    { name: 'scopeResolve', deps: ['scopeFinalize'], execute: resolveReferences },
    { name: 'scopeEmit', deps: ['scopeResolve'], execute: emitScopeEdges },
];
```

**优点**：
- 每个子阶段都有自己的进度条段
- 子阶段之间的自然检查点
- 如果需要，可以跳过单独的子阶段

**缺点**：
- 主要的流水线重组
- 需要管理子阶段之间的中间状态
- 可能由于开销而增加总运行时间

## 推荐方案

**即时**：为所有同步阶段实现**方案 C（流式日志记录器）**。这是一个 2 小时的修复，提供即时可观测性。

**短期**：为 `scopeResolution` 阶段实现**方案 A（setImmediate 让步）**。将 `runScopeResolution` 转换为异步，每 10K 引用站点设置让步点。

**中期**：为 CPU 最密集的阶段（`scopeResolution`、`communities`）评估**方案 B（工作线程）**。

## 实现：同步日志记录器

添加同步日志记录器实用程序：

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
        time: Date.now(),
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

在 `runScopeResolution` 中使用它：

```typescript
export function runScopeResolution(input, provider) {
    syncLog('scopeResolution', '开始文件提取');
    // ... 提取文件 ...
    syncLog('scopeResolution', `提取了 ${parsedFiles.length} 文件`);
    
    syncLog('scopeResolution', '开始 finalizeScopeModel');
    const finalized = finalizeScopeModel(parsedFiles, ...);
    syncLog('scopeResolution', 'finalizeScopeModel 完成');
    
    syncLog('scopeResolution', `开始 resolveReferenceSites (${finalized.referenceSites.length} 站点)`);
    const { referenceIndex } = resolveReferenceSites(...);
    syncLog('scopeResolution', `resolveReferenceSites 完成 (${referenceIndex.bySourceScope.size} 源)`);
    
    // ... 等等 ...
}
```

## 实现：异步让步

将 `runScopeResolution` 转换为异步：

```typescript
export async function runScopeResolution(input, provider) {
    // 文件提取
    const parsedFiles = [];
    for (let i = 0; i < input.files.length; i++) {
        parsedFiles.push(extractParsedFile(input.files[i], ...));
        if (i % 100 === 0 && input.onProgress) {
            await new Promise(r => setImmediate(r));
            input.onProgress({ phase: 'scopeResolution:extract', percent: (i / input.files.length) * 10 });
        }
    }
    
    const finalized = finalizeScopeModel(parsedFiles, ...);
    await new Promise(r => setImmediate(r));
    
    // 带让步的引用解析
    const sites = finalized.referenceSites;
    const BATCH_SIZE = 10_000;
    for (let i = 0; i < sites.length; i += BATCH_SIZE) {
        const batch = sites.slice(i, i + BATCH_SIZE);
        for (const site of batch) {
            // ... 解析站点 ...
        }
        await new Promise(r => setImmediate(r));
        if (input.onProgress) {
            input.onProgress({ 
                phase: 'scopeResolution:resolve', 
                percent: 20 + (i / sites.length) * 50 
            });
        }
    }
    
    // ... 发射阶段带类似模式 ...
}
```