# 设计：流水线可观测性与断点续传（Checkpoint）

## 问题

当前流水线是**全有或全无**的：任何阶段崩溃或进程被终止，都必须从头开始重新索引。对于需要 40+ 分钟的大型仓库，这意味着：

| 场景 | 当前行为 | 期望行为 |
|------|---------|---------|
| scopeResolution 运行 60 分钟后 OOM | 全部丢失，重新从 scan 开始 | **从 scopeResolution 之前恢复** |
| CI 构建超时（2 小时限制） | 全部丢失 | **已完成的阶段保留，下次继续** |
| 运维人员误杀进程 | 全部丢失 | **优雅终止，下次从 checkpoint 恢复** |
| 需要诊断某个阶段的性能 | 无结构化数据 | **完整 metrics + trace + 健康检查** |

此外，当前流水线缺乏**结构化可观测性**：
- 只有文本日志，无法聚合分析
- 无法区分"正常运行"和"已卡死"
- 无法追踪历史性能趋势

## 核心设计原则

**绝不损失精度**：
- Checkpoint 只保存已完成阶段的**精确输出**，不做采样或近似
- 恢复后从下一阶段开始，已完成的阶段结果 100% 复用
- 可观测性数据（metrics/trace）不影响计算结果

## 方案一：阶段级 Checkpoint 断点续传

### 设计目标

1. **阶段级粒度**：每个阶段完成后立即持久化其输出
2. **幂等性**：同一阶段重复执行多次，结果一致（或检测到已完成则跳过）
3. **自动恢复**：启动时检测已完成的阶段，自动跳过
4. **手动清理**：提供命令清除 checkpoint，强制重新索引

### Checkpoint 状态机

```
[未开始] ──execute──▶ [运行中] ──success──▶ [已完成 + checkpoint]
                            │
                            └──fail/terminate──▶ [下次恢复时重试]
```

### Checkpoint 持久化格式

```typescript
// core/ingestion/checkpoint/checkpoint-store.ts

interface Checkpoint {
  version: number;           // checkpoint 格式版本，用于迁移
  repoPath: string;
  repoCommit: string;        // git commit hash，代码变更时失效
  startedAt: number;
  updatedAt: number;
  phases: Map<string, PhaseCheckpoint>;
  globalState: Record<string, unknown>;
}

interface PhaseCheckpoint {
  phaseName: string;
  status: 'pending' | 'running' | 'completed' | 'failed';
  startedAt?: number;
  completedAt?: number;
  outputKey: string;         // 指向 LadybugDB 或文件系统中的阶段输出
  checksum: string;          // 输出数据校验和
  metrics?: PhaseMetrics;    // 阶段执行指标
}

class CheckpointStore {
  private readonly baseDir: string;

  constructor(repoPath: string) {
    this.baseDir = path.join(repoPath, '.gitnexus', 'checkpoints');
  }

  async save(checkpoint: Checkpoint): Promise<void> {
    const tmpFile = `${this.baseDir}/checkpoint-${Date.now()}.tmp`;
    const finalFile = `${this.baseDir}/latest.json`;

    // 原子写入：先写临时文件，再重命名
    await fs.promises.mkdir(this.baseDir, { recursive: true });
    await fs.promises.writeFile(tmpFile, JSON.stringify(checkpoint, null, 2));
    await fs.promises.rename(tmpFile, finalFile);
  }

  async load(): Promise<Checkpoint | undefined> {
    try {
      const data = await fs.promises.readFile(`${this.baseDir}/latest.json`, 'utf-8');
      return JSON.parse(data) as Checkpoint;
    } catch {
      return undefined;
    }
  }

  async clear(): Promise<void> {
    await fs.promises.rm(this.baseDir, { recursive: true, force: true });
  }

  /**
   * 验证 checkpoint 是否仍然有效：
   * - repo commit 是否变更（代码变更后必须重新索引）
   * - checkpoint 版本是否兼容
   */
  isValid(checkpoint: Checkpoint, currentCommit: string): boolean {
    if (checkpoint.repoCommit !== currentCommit) {
      return false; // 代码已变更，checkpoint 失效
    }
    if (checkpoint.version !== CURRENT_CHECKPOINT_VERSION) {
      return false; // 格式版本不兼容
    }
    return true;
  }
}
```

### 阶段输出持久化

每个阶段的输出需要序列化到持久化存储。不同阶段的输出类型不同：

```typescript
// core/ingestion/checkpoint/phase-output-serializer.ts

interface PhaseOutputSerializer<T> {
  serialize(output: T): Promise<string>;       // 返回存储 key
  deserialize(key: string): Promise<T>;        // 从存储 key 恢复
  delete(key: string): Promise<void>;          // 清理旧数据
}

// scan 阶段输出：文件列表（小，直接存 JSON）
class ScanOutputSerializer implements PhaseOutputSerializer<ScannedFile[]> {
  async serialize(output: ScannedFile[]): Promise<string> {
    const key = `scan-output-${Date.now()}.json`;
    await fs.promises.writeFile(`${this.baseDir}/${key}`, JSON.stringify(output));
    return key;
  }
  async deserialize(key: string): Promise<ScannedFile[]> {
    const data = await fs.promises.readFile(`${this.baseDir}/${key}`, 'utf-8');
    return JSON.parse(data);
  }
  // ...
}

// crossFile 阶段输出：边沿（大，用流式二进制格式）
class CrossFileOutputSerializer implements PhaseOutputSerializer<EdgeSink> {
  async serialize(sink: EdgeSink): Promise<string> {
    // EdgeSink 已经是文件格式，直接返回文件路径
    return sink.filePath;
  }
  async deserialize(key: string): Promise<EdgeSink> {
    return new FileEdgeSinkFromExisting(key);
  }
  // ...
}

// parse 阶段输出：AST（大，用 LadybugDB 或追加文件）
class ParseOutputSerializer implements PhaseOutputSerializer<ParsedFile[]> {
  async serialize(output: ParsedFile[]): Promise<string> {
    // 写入 SQLite / LadybugDB，返回查询 key
    const batchId = await db.insertParsedFiles(output);
    return `db://parsed-files/${batchId}`;
  }
  async deserialize(key: string): Promise<ParsedFile[]> {
    const batchId = key.replace('db://parsed-files/', '');
    return db.readParsedFiles(batchId);
  }
  // ...
}
```

### 流水线集成：自动跳过已完成阶段

```typescript
// core/ingestion/pipeline/checkpoint-aware-pipeline.ts

export async function runPipelineWithCheckpoint(
  repoPath: string,
  onProgress: (p: Progress) => void,
  options?: PipelineOptions
): Promise<PipelineOutput> {
  const currentCommit = await getGitCommit(repoPath);
  const checkpointStore = new CheckpointStore(repoPath);
  let checkpoint = await checkpointStore.load();

  // 如果 checkpoint 无效（commit 变更或格式不兼容），清除后重新开始
  if (checkpoint && !checkpointStore.isValid(checkpoint, currentCommit)) {
    logger.info('Checkpoint 已失效（代码已变更或版本不兼容），重新开始索引');
    await checkpointStore.clear();
    checkpoint = undefined;
  }

  // 如果没有 checkpoint，创建新的
  if (!checkpoint) {
    checkpoint = {
      version: CURRENT_CHECKPOINT_VERSION,
      repoPath,
      repoCommit: currentCommit,
      startedAt: Date.now(),
      updatedAt: Date.now(),
      phases: new Map(),
      globalState: {},
    };
  }

  const phases = buildPhaseList(options);
  const results: PhaseResults = {};

  for (const phase of phases) {
    const phaseCp = checkpoint.phases.get(phase.name);

    // 如果该阶段已完成且输出有效，直接复用
    if (phaseCp?.status === 'completed' && phaseCp.outputKey) {
      logger.info(`阶段 '${phase.name}' 已完成，从 checkpoint 恢复`);
      const serializer = getSerializer(phase.name);
      results[phase.name] = await serializer.deserialize(phaseCp.outputKey);
      onProgress({ phase: phase.name, percent: 100, message: '从 checkpoint 恢复' });
      continue;
    }

    // 否则执行该阶段
    logger.info(`阶段 '${phase.name}' 开始执行`);
    checkpoint.phases.set(phase.name, {
      phaseName: phase.name,
      status: 'running',
      startedAt: Date.now(),
      outputKey: '',
      checksum: '',
    });
    await checkpointStore.save(checkpoint);

    try {
      const phaseInput = buildPhaseInput(phase, results, options);
      const phaseOutput = await runPhaseWithTimeout(phase, phaseInput, onProgress);

      // 序列化输出并保存 checkpoint
      const serializer = getSerializer(phase.name);
      const outputKey = await serializer.serialize(phaseOutput);
      const checksum = await computeChecksum(outputKey);

      checkpoint.phases.set(phase.name, {
        phaseName: phase.name,
        status: 'completed',
        startedAt: checkpoint.phases.get(phase.name)!.startedAt,
        completedAt: Date.now(),
        outputKey,
        checksum,
      });
      checkpoint.updatedAt = Date.now();
      results[phase.name] = phaseOutput;

      await checkpointStore.save(checkpoint);
      logger.info(`阶段 '${phase.name}' 完成，checkpoint 已保存`);

    } catch (err) {
      // 标记失败，下次可重试
      checkpoint.phases.set(phase.name, {
        phaseName: phase.name,
        status: 'failed',
        startedAt: checkpoint.phases.get(phase.name)!.startedAt,
        outputKey: '',
        checksum: '',
      });
      await checkpointStore.save(checkpoint);
      throw err;
    }
  }

  // 全部完成后，可选清理 checkpoint（保留用于审计）
  // await checkpointStore.clear();

  return extractFinalResults(results);
}
```

### 阶段输出存储策略

不同阶段的输出大小和访问模式不同，采用不同的存储策略：

| 阶段 | 输出大小 | 存储策略 | 理由 |
|------|---------|---------|------|
| scan | ~MB | JSON 文件 | 小，快速读写 |
| structure | ~MB | JSON 文件 | 小，快速读写 |
| parse | ~GB | SQLite / LadybugDB | 大，需要查询索引 |
| crossFile | ~GB | 追加二进制文件 | 大，顺序读取即可 |
| scopeResolution | ~GB | SQLite / LadybugDB | 大，需要查询索引 |
| communities | ~MB | JSON 文件 | 社区分配，小 |
| processes | ~MB | JSON 文件 | 进程分析结果，小 |

### 崩溃恢复示例

**场景**：Percona 索引在 scopeResolution 阶段运行 60 分钟后因 OOM 崩溃。

**当前行为**：
```
scan → structure → parse → crossFile → scopeResolution(OOM 崩溃)
全部丢失，下次重新从 scan 开始（再花 40+ 分钟）
```

**Checkpoint 优化后行为**：
```
scan ✓ → structure ✓ → parse ✓ → crossFile ✓ → scopeResolution(OOM 崩溃)
下次启动时：
  scan     → 检测到 checkpoint 已完成，跳过（0 秒）
  structure → 检测到 checkpoint 已完成，跳过（0 秒）
  parse    → 检测到 checkpoint 已完成，跳过（0 秒）
  crossFile → 检测到 checkpoint 已完成，跳过（0 秒）
  scopeResolution → 状态为 failed，重新执行（~15 分钟）
总恢复时间：~15 分钟（而非 40+ 分钟）
```

### Checkpoint 清理策略

```typescript
// CLI 命令支持
gitnexus index --repo /path/to/repo          // 正常索引，自动使用 checkpoint
gitnexus index --repo /path/to/repo --force   // 清除 checkpoint，强制重新索引
gitnexus index --repo /path/to/repo --clean   // 仅清除 checkpoint 文件，不执行索引
```

定期自动清理：
- checkpoint 保留最近 3 次成功的索引
- 超过 7 天的旧 checkpoint 自动删除

## 方案二：结构化可观测性体系

### 1. 阶段级 Metrics 收集器

```typescript
// core/ingestion/observability/phase-metrics.ts

export interface PhaseMetrics {
  phaseName: string;
  startTime: number;
  endTime?: number;
  durationMs?: number;
  itemsProcessed: number;
  itemsPerSecond?: number;
  peakMemoryMB?: number;
  peakCpuPercent?: number;
  subPhases: SubPhaseMetrics[];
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

    this.heartbeatInterval = setInterval(() => this.heartbeat(), 5000);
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

外部监控脚本：

```bash
#!/bin/bash
# health-check.sh
LOG_FILE=".gitnexus/sync-phase.log"
PHASE="scopeResolution"
TIMEOUT=120000

while true; do
  LAST_HEARTBEAT=$(grep '"phase":"'$PHASE'"' "$LOG_FILE" 2>/dev/null | tail -1 | jq -r '.time // 0')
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
  private traceId: string;

  constructor(traceId: string) {
    this.traceId = traceId;
  }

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
```

### 4. 可观测性数据汇总

每次索引完成后，生成 `index-report.json`：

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
      "peakMemoryMB": 512,
      "status": "completed"
    },
    {
      "name": "crossFile",
      "durationMs": 420000,
      "itemsProcessed": 21032,
      "itemsPerSecond": 50,
      "peakMemoryMB": 6144,
      "status": "completed",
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
      "status": "completed",
      "errors": []
    }
  ],
  "traceFile": ".gitnexus/trace.jsonl",
  "logFile": ".gitnexus/sync-phase.log",
  "checkpointFile": ".gitnexus/checkpoints/latest.json"
}
```

## 方案三：全内存构建 → 流式增量输出

### 当前问题

所有阶段都存在"全内存累积，阶段结束才输出"的模式：

```
阶段开始
  ├─ 累积数据到内存（数组 / Map / Graph）
  ├─ 累积...（内存持续增长）
  ├─ 累积...（达到峰值）
  └─ 阶段结束 → 一次性写入 LadybugDB
```

### 目标模式

```
阶段开始
  ├─ 处理批次 1 → 输出到临时存储 → 释放批次 1 内存
  ├─ 处理批次 2 → 输出到临时存储 → 释放批次 2 内存
  ├─ 处理批次 3 → 输出到临时存储 → 释放批次 3 内存
  └─ 阶段结束 → 临时存储已包含全部结果
```

### 各阶段流式输出改造

#### crossFile 阶段

已实现于 [01-memory-optimization.md](01-memory-optimization.md)：
- Worker 每批次结果 → `FileEdgeSink.appendBatch()` → 磁盘
- 阶段结束 → `FileEdgeSink.readAll()` 流式读取 → LadybugDB

#### parse 阶段

```typescript
// 当前：所有 ParsedFile 累积在数组中
const parsedFiles: ParsedFile[] = [];
for (const file of files) {
  parsedFiles.push(await parseFile(file));
}
await saveAllToDb(parsedFiles); // 阶段结束才写入

// 优化：每 100 个文件批量写入
const BATCH_SIZE = 100;
let batch: ParsedFile[] = [];
for (const file of files) {
  batch.push(await parseFile(file));
  if (batch.length >= BATCH_SIZE) {
    await db.insertParsedFiles(batch);
    batch = []; // 释放引用
  }
}
if (batch.length > 0) await db.insertParsedFiles(batch);
```

#### scopeResolution 阶段

```typescript
// 当前：所有 resolved 引用累积在 Map 中
const resolved = new Map<ReferenceSite, LookupResult>();
for (const site of referenceSites) {
  resolved.set(site, lookupForSite(site, ...));
}
await emitAllEdges(resolved); // 阶段结束才发射边沿

// 优化：每 10,000 站点批量发射
const EMIT_BATCH = 10_000;
let batch = new Map<ReferenceSite, LookupResult>();
for (const site of referenceSites) {
  batch.set(site, lookupForSite(site, ...));
  if (batch.size >= EMIT_BATCH) {
    await emitEdgeBatch(batch);
    batch = new Map(); // 释放引用
  }
}
if (batch.size > 0) await emitEdgeBatch(batch);
```

### 流式输出的关键收益

| 指标 | 全内存累积 | 流式增量输出 |
|------|-----------|-------------|
| 内存峰值 | 与数据总量成正比 | 与批次大小成正比 |
| 崩溃后损失 | 100% | < 5% |
| 支持断点续传 | 否 | 是 |
| 写入延迟 | 阶段结束时一次性写入 | 持续写入，I/O 平滑 |

## 实施顺序

1. **阶段 1（1 天）**：实现 `CheckpointStore` + `PhaseOutputSerializer` 框架
2. **阶段 2（1 天）**：改造 `runPipelineFromRepo` 为 checkpoint-aware，先支持 scan/structure/parse 阶段
3. **阶段 3（2 天）**：改造 crossFile 阶段为流式输出（FileEdgeSink）+ checkpoint
4. **阶段 4（2 天）**：改造 scopeResolution 阶段为流式发射 + checkpoint
5. **阶段 5（1 天）**：实现 `PhaseMetricsCollector` + `PhaseHealthMonitor`
6. **阶段 6（1 天）**：实现 `PipelineTracer` + `index-report.json` 生成
7. **阶段 7（持续）**：基于历史 metrics 数据建立性能基线，识别回归

## 预期收益

| 指标 | 当前 | 优化后 |
|------|------|--------|
| 崩溃后恢复时间 | 100% 重跑（40+ 分钟） | **仅重跑失败阶段（< 15 分钟）** |
| 内存峰值模式 | 全内存累积 | **流式增量，峰值恒定** |
| 可观测性 | 文本日志 | **Metrics + Trace + Health Check** |
| 卡死检测 | 手动 top | **自动心跳超时检测** |
| 性能趋势 | 无历史数据 | **index-report.json 历史对比** |
