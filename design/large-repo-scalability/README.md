# 大型仓库可扩展性优化设计

## 执行摘要

GitNexus 在索引大型代码库时失败（已在 Percona Server ~21K C++ 文件、~1.5GB 源码；Linux 内核 ~60K C/h 文件、~1.26GB 源码 上测试），原因包括内存耗尽、病态同步算法以及不可中断的 CPU 密集型计算。

本文档提出多管齐下的优化策略，使 GitNexus 能够可靠地索引包含 20K+ 文件和 1GB+ 源码的仓库。

## 测试结果摘要

| 尝试 | 堆内存 | 阶段 | 持续时间 | 结果 |
|---------|------|--------|----------|--------|
| Percona #1 | 16 GB | 全部 | ~47 分钟 | GC 抖动，被终止 |
| Percona #2 | 24 GB | 全部 | ~62 分钟 | GC 抖动，被终止 |
| Percona #3 | 32 GB | 全部 | ~62 分钟 | GC 抖动，被终止 |
| Percona #4 | 48 GB | 全部 | ~118 分钟 | scopeResolution 卡住，被终止 |
| Percona #5 | 48 GB | 跳过 graph + scopeResolution | ~36 分钟 | 流水线崩溃（环境变量 bug） |

**关键发现**：`crossFile` 阶段内存峰值需要 >32 GB（Percona）。`scopeResolution` 阶段在 C++（21K 文件）上表现病态。`communities` 阶段使用同步的 Leiden 算法，无法被超时中断。

## 问题领域

1. **[内存：crossFile 阶段](01-memory-optimization.md)** —— 在内存中构建所有跨文件符号关系，导致 RSS 峰值超过可用堆内存并触发 GC 抖动。

2. **[性能：scopeResolution 阶段](02-scope-resolution-performance.md)** —— C/C++ 作用域解析执行数百万次同步的 7 步查找和边沿发射，没有进度可见性，看起来无限期挂起。

3. **[可靠性：communities 阶段](03-communities-phase-reliability.md)** —— `leiden.detailed()` 来自 `graphology-communities-leiden` 的 CPU 密集型同步代码，`Promise.race` 无法中断。

4. **[弹性：流水线配置](04-pipeline-resilience.md)** —— 基于环境变量的阶段跳过在 `buildPhaseList()` 和结果提取逻辑之间不一致。

5. **[可观测性：进度报告](05-progress-reporting.md)** —— `scopeResolution` 中的同步子阶段不提供中间进度更新，无法区分挂起和缓慢进度。

## 推荐实施优先级

| 优先级 | 问题 | 工作量 | 影响 |
|----------|-------|--------|--------|
| P0 | 修复 communities 阶段超时 | 小 | 关键 —— 防止无限挂起 |
| P0 | 修复流水线环境变量一致性 | 小 | 关键 —— 防止崩溃 |
| P1 | scopeResolution 增量/流式处理 | 中 | 高 —— 启用 C++ 索引 |
| P1 | crossFile 内存流式处理 | 中 | 高 —— 减少堆内存压力 |
| P2 | 堆内存计算改进 | 小 | 中 —— 更好的默认值 |
| P2 | 同步阶段进度报告 | 小 | 中 —— 更好的用户体验 |
