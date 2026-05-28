# 大型仓库可扩展性优化设计

## 执行摘要

GitNexus 在索引大型代码库时失败（已在 Percona Server ~21K C++ 文件、~1.5GB 源码；Linux 内核 ~60K C/h 文件、~1.26GB 源码 上测试），核心瓶颈是**内存消耗过大**与**构建时间过长**，同时部分阶段存在可靠性问题。

本文档提出的优化策略**不损失任何精度**，全部基于精确算法，通过数据结构压缩、并行计算和缓存优化来同时降低内存占用和构建时间。

## 测试结果摘要

| 尝试 | 堆内存 | 阶段 | 持续时间 | 结果 |
|---------|------|--------|----------|--------|
| Percona #1 | 16 GB | 全部 | ~47 分钟 | GC 抖动，内存不足 |
| Percona #2 | 24 GB | 全部 | ~62 分钟 | GC 抖动，内存不足 |
| Percona #3 | 32 GB | 全部 | ~62 分钟 | GC 抖动，内存不足 |
| Percona #4 | 48 GB | 全部 | ~118 分钟 | scopeResolution CPU 挂起 |
| Percona #5 | 48 GB | 跳过 graph + scopeResolution | ~36 分钟 | 流水线崩溃（env var bug） |

**关键发现**：
- `crossFile` 阶段内存峰值需要 >32 GB（21K C++ 文件），原因是边沿用 JS 对象存储，每条边内存开销 ~200 字节
- `scopeResolution` 阶段在 C++（21K 文件）上单线程执行 79+ 分钟，且无进度输出
- `communities` 阶段 Leiden 算法是同步阻塞的，无法中断

## 优化目标（不损失精度）

| 目标 | 当前状态 | 优化后目标 | 手段 |
|------|---------|-----------|------|
| crossFile 内存峰值 | ~26 GB | <8 GB | 紧凑数据结构（Typed Arrays）、CSR 格式 |
| crossFile 执行时间 | ~30 分钟 | <8 分钟 | Worker 线程并行批处理 |
| scopeResolution 执行时间 | 79+ 分钟 | <15 分钟 | Worker 并行 + Lookup 缓存 |
| communities 可靠性 | 无限挂起 | 可超时中断 | Worker 线程执行完整 Leiden |
| 总索引时间 | >118 分钟 | <40 分钟 | 并行化 + 数据结构优化 |

## 核心优化原则

**绝不损失精度**：
- 不采样、不近似、不跳过任何文件
- 所有边沿和引用点都精确计算
- 优化手段仅限：数据结构压缩、并行计算、缓存记忆化

## 问题与方案对应

1. **[内存+时间：crossFile 阶段](01-memory-optimization.md)** —— 用 Typed Arrays + CSR 格式替代 JS 对象存储边沿（内存减少 70-80%），Worker 线程并行批处理（时间缩短至 1/4~1/8）

2. **[内存+时间：scopeResolution 阶段](02-scope-resolution-performance.md)** —— Worker 线程并行解析引用站点 + MRO 预计算缓存 + Lookup 结果记忆化

3. **[可靠性：communities 阶段](03-communities-phase-reliability.md)** —— Worker 线程执行完整 Leiden 算法（零精度损失），支持超时 terminate

4. **[弹性：流水线配置](04-pipeline-resilience.md)** —— 环境变量与代码配置统一，防止阶段跳过不一致导致的崩溃

5. **[可观测性：进度报告](05-progress-reporting.md)** —— 同步阶段定期 setImmediate 让步，输出细粒度进度和子阶段耗时统计，结构化 Metrics + Trace + Health Check

6. **[可观测性与断点续传](06-observability-checkpoint.md)** —— 阶段级 + 细粒度 Checkpoint（crossFile 批次级、parse 文件级、scopeResolution 子阶段级 + 引用站点级），崩溃后仅重跑未完成的最小单元；全内存累积改为流式增量输出；心跳健康检查、结构化 Trace 与 Metrics

---

## Implementation Status

> Updated: 2026-05-27

| # | 文档 | 总体状态 | 关键已完成 | 关键未完成 |
|---|------|---------|-----------|-----------|
| 1 | [crossFile 内存优化](01-memory-optimization.md) | **已完成** | CompactEdgeStore + CSR 视图、CompactSymbolIndex、FileEdgeSink（批次增量刷盘）、cross-file-worker.ts（Transferable ArrayBuffer） | — |
| 2 | [scopeResolution 性能](02-scope-resolution-performance.md) | **已完成** | `scope-resolution-worker.ts`、LookupResultCache（FNV-1a 复合键）、MroCache（Set 化 O(1) ancestor）、emit-references.ts 异步 10K 批次 + yieldControl、run.ts 4 子阶段 metrics + syncLog | — |
| 3 | [communities 可靠性](03-communities-phase-reliability.md) | **已完成** | `runLeidenInWorker()` + 60s 超时 + `worker.terminate()` + 降级回退（社区 0）、紧凑二进制图序列化（≥50K 边自动切至 Uint32Array） | — |
| 4 | [流水线弹性](04-pipeline-resilience.md) | **已完成** | `pipeline-config.ts`（集中式配置）、env var 跳过一致性修复、`runPhaseWithTimeout()`、PhaseHealthMonitor、PHASE_CRITICALITY 优雅降级 | — |
| 5 | [进度报告与可观测性](05-progress-reporting.md) | **已完成** | `yieldControl()`、`syncLog`（fs.writeSync）、PhaseMetricsCollector（子阶段 + 内存峰值）、PhaseHealthMonitor、PipelineTracer（trace.jsonl）、`index-report.json` | — |
| 6 | [断点续传 Checkpoint](06-observability-checkpoint.md) | **已完成** | 阶段级 CheckpointStore、细粒度 checkpoint（crossFile 批次级 / parse 文件级 / scopeResolution 子阶段级）、FileEdgeSink 流式增量输出、PhaseMetricsCollector、PhaseHealthMonitor、PipelineTracer + `trace.jsonl`、`index-report.json` | — |
