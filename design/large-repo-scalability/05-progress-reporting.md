# 设计：同步阶段的进度报告与可观测性

## 实现状态

> Updated: 2026-05-27 | **Status: 已完成**

| 方案 | 状态 | 说明 |
|------|------|------|
| `yieldControl()` 通用工具 | ✅ 已实现 | `core/ingestion/utils/yield-control.ts` 存在，含 `yieldEvery(n)` |
| scopeResolution 异步让步 | ✅ 已实现 | `resolve-references.ts` extract（每100文件）+ resolve（每50K站点）+ `emit-references.ts`（每50K边沿）均 `await yieldControl()` |
| crossFile 进度报告 | ✅ 已实现 | `cross-file.ts` 每25文件报告一次 `onProgress`；`cross-file-impl.ts` 每 `PROGRESS_INTERVAL` 文件报告 |
| 同步日志记录器 (`syncLog`) | ✅ 已实现 | `src/core/ingestion/utils/sync-logger.ts`：`fs.writeSync` 绕过事件循环，支持同步阶段实时落盘 |
| `PhaseMetricsCollector` | ✅ 已实现 | `src/core/ingestion/observability/phase-metrics.ts`：子阶段起止、内存峰值（2s 采样）、吞吐量、错误记录 |
| `PhaseHealthMonitor` | ✅ 已实现 | `src/core/ingestion/observability/health-monitor.ts`：5s 心跳间隔，超时检测，生成 `PhaseHealthTimeout` |
| `PipelineTracer` | ✅ 已实现 | `src/core/ingestion/observability/pipeline-trace.ts`：分布式追踪风格 span，输出 `trace.jsonl` |
| `index-report.json` | ✅ 已实现 | `runPipelineFromRepo()` 阶段完成后写入 `.gitnexus/index-report.json` |
| 子阶段耗时统计 | ✅ 已实现 | `scope-resolution/pipeline/run.ts` 内 `PhaseMetricsCollector` 追踪 4 子阶段（extract/finalize/resolve/emit）+ syncLog |

---

## 问题

多个流水线阶段（`scopeResolution`、`communities`、`crossFile`）执行长时间运行的同步计算，阻塞 JavaScript 事件循环。这导致三个严重问题：

| 问题 | 实测行为 | 目标行为 |
|------|---------|---------|
| 进度条冻结 | 79 分钟停留在同一百分比 | 每 2~5 秒更新一次 |
| 日志静默 | 零日志输出，无法区分缓慢 vs 挂起 | 每个子阶段开始/结束都记录 |
| 信号不可处理 | 无法响应 SIGTERM、SIGINT | 可优雅终止 |
| **缺乏结构化指标** | 只有文本日志，无法聚合分析 | **Metrics + Trace + Health Check** |

### 根因

JavaScript 单线程事件循环意味着同步代码无法：
- 处理 `setTimeout`/`setInterval` 回调以更新进度
- 写入 stdout/stderr 进行日志记录
- 处理传入的信号或消息
- 收集和上报结构化性能指标

## 核心优化原则

**绝不损失精度**：
- 进度报告不改变任何计算结果
- 只是将同步循环重构为异步循环，插入 `setImmediate` 让步点
- 让步点的唯一作用是释放事件循环，让进度回调和日志有机会执行

## 方案一：定期 setImmediate 让步（最小侵入、零精度损失）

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

## 方案二：结构化可观测性体系（Metrics + Trace + Health Check）

进度报告仅解决"人类可读"问题。对于大型仓库的持续优化，需要**结构化、可聚合、可查询**的可观测性数据。

### 1. 阶段级 Metrics 收集器

```typescript
// core/ingestion/observability/phase-metrics.ts

export interface PhaseMetrics {
  phaseName: string;
  startTime: number;
  endTime?: number;
  durationMs?: number;
  // 吞吐量指标
  itemsProcessed: number;
  itemsPerSecond?: number;
  // 资源指标
  peakMemoryMB?: number;
  peakCpuPercent?: number;
  // 子阶段明细
  subPhases: SubPhaseMetrics[];
  // 错误统计
  errors: Array<{ time: number; message: string; recoverable: boolean }>;
}

export interface SubPhaseMetrics {
  name: string;
  startTime: number;
  endTime?: number;
  itemCount?: number;
  throughput?: number;
}

class PhaseMetricsCollector {
  private metrics: PhaseMetrics;
  private currentSubPhase?: SubPhaseMetrics;
  private memoryCheckInterval?: NodeJS.Timeout;
  private peakMemory = 0;

  constructor(phaseName: string) {
    this.metrics = {
      phaseName,
      startTime: Date.now(),
      itemsProcessed: 0,
      subPhases: [],
      errors: [],
    };
    this.startMemoryMonitoring();
  }

  startSubPhase(name: string): void {
    this.currentSubPhase = { name, startTime: Date.now() };
  }

  endSubPhase(itemCount?: number): void {
    if (!this.currentSubPhase) return;
    this.currentSubPhase.endTime = Date.now();
    const duration = this.currentSubPhase.endTime - this.currentSubPhase.startTime;
    this.currentSubPhase.itemCount = itemCount;
    this.currentSubPhase.throughput = itemCount ? itemCount / (duration / 1000) : undefined;
    this.metrics.subPhases.push(this.currentSubPhase);
    this.currentSubPhase = undefined;
  }

  recordProgress(processed: number, total: number): void {
    this.metrics.itemsProcessed = processed;
  }

  recordError(message: string, recoverable: boolean): void {
    this.metrics.errors.push({ time: Date.now(), message, recoverable });
  }

  finalize(): PhaseMetrics {
    this.metrics.endTime = Date.now();
    this.metrics.durationMs = this.metrics.endTime - this.metrics.startTime;
    this.metrics.itemsPerSecond = this.metrics.itemsProcessed / (this.metrics.durationMs / 1000);
    this.metrics.peakMemoryMB = Math.round(this.peakMemory / 1024 / 1024);
    if (this.memoryCheckInterval) clearInterval(this.memoryCheckInterval);
    return this.metrics;
  }

  private startMemoryMonitoring(): void {
    this.memoryCheckInterval = setInterval(() => {
      const usage = process.memoryUsage();
      this.peakMemory = Math.max(this.peakMemory, usage.heapUsed);
    }, 1000);
  }
}

// 使用示例
export async function runScopeResolutionAsync(input, provider, onProgress) {
  const metrics = new PhaseMetricsCollector('scopeResolution');

  metrics.startSubPhase('extractParsedFile');
  const parsedFiles = await extractWithProgress(input.files, ...);
  metrics.endSubPhase(parsedFiles.length);

  metrics.startSubPhase('finalizeScopeModel');
  const finalized = finalizeScopeModel(parsedFiles, provider);
  metrics.endSubPhase(finalized.scopes.size);

  metrics.startSubPhase('resolveReferenceSites');
  const resolved = await resolveWithProgress(finalized.referenceSites, ...);
  metrics.endSubPhase(resolved.size);

  const result = metrics.finalize();
  syncLog('metrics', JSON.stringify(result));
  return { ...output, metrics: result };
}
```

### 2. 心跳与健康检查

长时间运行的阶段需要定期发送心跳，否则外部监控无法区分"正常运行"和"已卡死"。

```typescript
// core/ingestion/observability/health-monitor.ts

export class PhaseHealthMonitor {
  private lastHeartbeat = Date.now();
  private timeout: NodeJS.Timeout;
  private heartbeatInterval: NodeJS.Timeout;
  private phaseName: string;
  private timeoutMs: number;

  constructor(phaseName: string, timeoutMs: number = 60_000) {
    this.phaseName = phaseName;
    this.timeoutMs = timeoutMs;

    // 每 5 秒发送一次心跳
    this.heartbeatInterval = setInterval(() => this.heartbeat(), 5000);

    // 每 10 秒检查一次是否超时
    this.timeout = setInterval(() => {
      const elapsed = Date.now() - this.lastHeartbeat;
      if (elapsed > timeoutMs) {
        const err = new Error(
          `阶段 '${phaseName}' 健康检查失败 —— ${elapsed}ms 内无心跳（阈值 ${timeoutMs}ms）`
        );
        err.name = 'PhaseHealthTimeout';
        throw err;
      }
    }, timeoutMs / 2);
  }

  heartbeat(): void {
    this.lastHeartbeat = Date.now();
    // 心跳信息写入同步日志，即使事件循环阻塞也能被外部脚本读取
    syncLog('heartbeat', JSON.stringify({
      phase: this.phaseName,
      time: Date.now(),
      pid: process.pid,
    }));
  }

  dispose(): void {
    clearInterval(this.heartbeatInterval);
    clearInterval(this.timeout);
  }
}
```

外部监控脚本可通过 `tail -f sync-phase.log` 实时检测心跳：

```bash
#!/bin/bash
# health-check.sh —— 外部心跳监控脚本
LOG_FILE=".gitnexus/sync-phase.log"
PHASE="scopeResolution"
TIMEOUT=120000  # 2 分钟

while true; do
  LAST_HEARTBEAT=$(grep '"phase":"'$PHASE'"' "$LOG_FILE" | tail -1 | jq -r '.time // 0')
  NOW=$(date +%s%3N)
  ELAPSED=$((NOW - LAST_HEARTBEAT))
  if [ "$ELAPSED" -gt "$TIMEOUT" ]; then
    echo "ALERT: 阶段 $PHASE 已卡死 ${ELAPSED}ms，触发终止"
    kill -TERM $(pgrep -f gitnexus)
    exit 1
  fi
  sleep 30
done
```

### 3. 结构化 Trace（分布式追踪风格）

将每个索引任务视为一个 Trace，每个阶段为一个 Span，支持嵌套子 Span：

```typescript
// core/ingestion/observability/pipeline-trace.ts

interface TraceSpan {
  traceId: string;
  spanId: string;
  parentSpanId?: string;
  name: string;
  startTime: number;
  endTime?: number;
  tags: Record<string, string | number>;
  logs: Array<{ time: number; message: string }>;
}

class PipelineTracer {
  private spans: TraceSpan[] = [];
  private activeSpans = new Map<string, TraceSpan>();

  startSpan(name: string, parentSpanId?: string): string {
    const spanId = this.generateId();
    const span: TraceSpan = {
      traceId: this.traceId,
      spanId,
      parentSpanId,
      name,
      startTime: Date.now(),
      tags: {},
      logs: [],
    };
    this.spans.push(span);
    this.activeSpans.set(spanId, span);
    return spanId;
  }

  endSpan(spanId: string): void {
    const span = this.activeSpans.get(spanId);
    if (span) {
      span.endTime = Date.now();
      this.activeSpans.delete(spanId);
    }
  }

  addTag(spanId: string, key: string, value: string | number): void {
    const span = this.activeSpans.get(spanId);
    if (span) span.tags[key] = value;
  }

  log(spanId: string, message: string): void {
    this.activeSpans.get(spanId)?.logs.push({ time: Date.now(), message });
  }

  export(): TraceSpan[] {
    return this.spans.map(s => ({
      ...s,
      durationMs: s.endTime ? s.endTime - s.startTime : undefined,
    }));
  }

  private generateId(): string {
    return Math.random().toString(36).substring(2, 15);
  }
}

// 使用示例：全流水线追踪
const tracer = new PipelineTracer('index-' + repoName);

const pipelineSpan = tracer.startSpan('pipeline');
const scanSpan = tracer.startSpan('scan', pipelineSpan);
// ... 执行 scan ...
tracer.endSpan(scanSpan);

const crossFileSpan = tracer.startSpan('crossFile', pipelineSpan);
tracer.log(crossFileSpan, '开始 Worker 池初始化');
// ... 执行 crossFile ...
tracer.addTag(crossFileSpan, 'edgeCount', edgeCount);
tracer.endSpan(crossFileSpan);

tracer.endSpan(pipelineSpan);

// 输出 JSON Lines 格式，可被 Jaeger / Zipkin / 自定义仪表盘解析
fs.writeFileSync('.gitnexus/trace.jsonl', tracer.export().map(s => JSON.stringify(s)).join('\n'));
```

### 4. 可观测性数据汇总文件

每次索引完成后，生成一个结构化的 `index-report.json`：

```json
{
  "repo": "percona-server",
  "commit": "abc123",
  "startedAt": "2026-05-24T10:00:00Z",
  "completedAt": "2026-05-24T10:35:00Z",
  "totalDurationMs": 2100000,
  "phases": [
    {
      "name": "scan",
      "durationMs": 45000,
      "itemsProcessed": 21032,
      "itemsPerSecond": 467,
      "peakMemoryMB": 512
    },
    {
      "name": "crossFile",
      "durationMs": 420000,
      "itemsProcessed": 21032,
      "itemsPerSecond": 50,
      "peakMemoryMB": 6144,
      "subPhases": [
        { "name": "symbolIndex", "durationMs": 120000, "itemCount": 1245678 },
        { "name": "edgeResolution", "durationMs": 300000, "itemCount": 89012345 }
      ]
    },
    {
      "name": "scopeResolution",
      "durationMs": 780000,
      "itemsProcessed": 5432109,
      "itemsPerSecond": 6964,
      "peakMemoryMB": 8192,
      "errors": []
    }
  ],
  "traceFile": ".gitnexus/trace.jsonl",
  "logFile": ".gitnexus/sync-phase.log"
}
```

该文件可被：
- **CI 系统**解析，用于趋势分析（"本次索引比上周快还是慢？"）
- **告警系统**读取，发现异常指标（内存突增、吞吐量骤降）
- **开发者**直接查看，了解每个阶段的详细耗时

## 实施顺序

1. **立即（2 小时）**：部署 `syncLog` 同步日志记录器到 `runScopeResolution` 和 `crossFile` 阶段
2. **短期（1 天）**：将 `runScopeResolution` 转换为异步，每 10K 引用站点插入 `yieldControl()`
3. **中期（2 天）**：实现 `PhaseMetricsCollector` + `PhaseHealthMonitor`，每个阶段自动收集指标和心跳
4. **中期（3 天）**：实现 `PipelineTracer`，生成 `index-report.json` 和 `trace.jsonl`
5. **持续**：在每个子阶段添加计时和吞吐量统计，建立历史趋势基线
