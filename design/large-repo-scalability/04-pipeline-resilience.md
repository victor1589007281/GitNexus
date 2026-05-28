# 设计：流水线配置一致性与弹性

## 实现状态

> Updated: 2026-05-27 | **Status: 已完成**

| 方案 | 状态 | 说明 |
|------|------|------|
| 集中式 `PipelineConfig` | ✅ 已实现 | `src/core/ingestion/pipeline-config.ts`：`resolvePipelineConfig()` 统一解析 env var 与 options；`PHASE_TIMEOUTS`、`PHASE_CRITICALITY` 集中定义 |
| 环境变量跳过一致性 Bug | ✅ 已修复 | `buildPhaseList()` 与 `runPipelineFromRepo()` 共用同一 `PipelineConfig` 对象；新增 `getPhaseOutputOptional()` 防御性返回 `undefined` |
| 阶段超时强制执行 | ✅ 已实现 | `runner.ts` 内 `runPhaseWithTimeout()`：通用 Promise.race + setTimeout 框架，覆盖所有阶段 |
| `PhaseHealthMonitor` | ✅ 已实现 | `src/core/ingestion/observability/health-monitor.ts`：5s 心跳间隔，超时抛 `PhaseHealthTimeout` |
| 优雅降级（关键/非关键阶段） | ✅ 已实现 | `runner.ts` 内 `PHASE_CRITICALITY` 映射；非关键阶段（crossFile/scopeResolution/communities/processes）失败时返回空输出而非抛异常 |

---

## 问题

流水线支持通过环境变量跳过阶段（`GITNEXUS_SKIP_GRAPH_PHASES` 和 `GITNEXUS_SKIP_SCOPE_RESOLUTION`），但此配置未在整个流水线生命周期中一致应用：

### Bug 1：阶段跳过与结果提取不匹配

`buildPhaseList()` 检查 `options.skipGraphPhases` 和 `process.env.GITNEXUS_SKIP_GRAPH_PHASES`：

```typescript
function buildPhaseList(options) {
    const phases = [ /* ... */ ];
    const skipGraph = options?.skipGraphPhases || 
                      process.env.GITNEXUS_SKIP_GRAPH_PHASES === '1' || 
                      process.env.GITNEXUS_SKIP_GRAPH_PHASES === 'true';
    if (!skipGraph) {
        phases.push(mroPhase, communitiesPhase, processesPhase);
    }
    return phases;
}
```

但 `runPipelineFromRepo()` 在提取结果时只检查 `options.skipGraphPhases`：

```typescript
if (!options?.skipGraphPhases) {
    communityResult = getPhaseOutput(results, 'communities').communityResult;
    processResult = getPhaseOutput(results, 'processes').processResult;
}
```

**结果**：当设置了 `GITNEXUS_SKIP_GRAPH_PHASES=1` 但 `options.skipGraphPhases` 未定义时，阶段在执行期间被正确跳过，但结果提取崩溃：

```
Error: Phase 'communities' not found in resolved dependencies
```

### Bug 2：结果提取中缺少 skipScopeResolution

同样，如果通过 `GITNEXUS_SKIP_SCOPE_RESOLUTION=1` 跳过 `scopeResolution`，任何期望 `scopeResolution` 输出的下游代码都会崩溃。

## 影响

- 基于环境变量的阶段跳过对于图阶段是**损坏的**
- 用户无法通过环境变量可靠地跳过阶段
- 解决方法是在 options 对象中传递 `skipGraphPhases: true`，但 CLI 用户没有此控制权

## 建议的解决方案

### 方案 A：集中式阶段配置（推荐）

为 `buildPhaseList()` 和 `runPipelineFromRepo()` 都使用的阶段配置创建单一事实来源：

```typescript
// pipeline-config.ts
export interface PipelineConfig {
  skipGraphPhases: boolean;
  skipScopeResolution: boolean;
  skipMro: boolean;
}

export function resolvePipelineConfig(options?: Partial<PipelineConfig>): PipelineConfig {
  return {
    skipGraphPhases: Boolean(options?.skipGraphPhases || 
      process.env.GITNEXUS_SKIP_GRAPH_PHASES === '1' || 
      process.env.GITNEXUS_SKIP_GRAPH_PHASES === 'true'),
    skipScopeResolution: Boolean(options?.skipScopeResolution || 
      process.env.GITNEXUS_SKIP_SCOPE_RESOLUTION === '1' || 
      process.env.GITNEXUS_SKIP_SCOPE_RESOLUTION === 'true'),
    skipMro: Boolean(options?.skipMro || 
      process.env.GITNEXUS_SKIP_MRO_PHASE === '1' || 
      process.env.GITNEXUS_SKIP_MRO_PHASE === 'true'),
  };
}
```

然后更新 `buildPhaseList()` 和 `runPipelineFromRepo()`：

```typescript
function buildPhaseList(options) {
    const config = resolvePipelineConfig(options);
    const phases = [scanPhase, structurePhase, /* ... */, crossFilePhase];
    
    if (!config.skipScopeResolution) {
        phases.push(scopeResolutionPhase);
    }
    if (!config.skipGraphPhases) {
        phases.push(mroPhase, communitiesPhase, processesPhase);
    }
    return phases;
}

export const runPipelineFromRepo = async (repoPath, onProgress, options) => {
    const config = resolvePipelineConfig(options);
    const phases = buildPhaseList(config);
    // ... 运行流水线 ...
    
    if (!config.skipGraphPhases) {
        communityResult = getPhaseOutput(results, 'communities').communityResult;
        processResult = getPhaseOutput(results, 'processes').processResult;
    }
};
```

**优点**：
- 单一事实来源
- 消除整个类别的一致性错误
- 易于添加新的阶段跳过标志
- 可隔离测试

**缺点**：
- 需要重构现有代码
- 需要更新所有调用者

### 方案 B：防御性结果提取

不是假设阶段存在，而是让 `getPhaseOutput()` 对缺失的阶段返回 `undefined`：

```typescript
export function getPhaseOutput(results: PhaseResults, phaseName: string): PhaseOutput | undefined {
    const result = results[phaseName];
    if (result === undefined) {
        return undefined;
    }
    return result;
}
```

然后更新调用者以处理 `undefined`：

```typescript
const communitiesOutput = getPhaseOutput(results, 'communities');
const communityResult = communitiesOutput?.communityResult;
```

**优点**：
- 防御性编程 —— 无论阶段缺失的原因是什么都有效
- 对现有代码的更改最小
- 向后兼容

**缺点**：
- 静默忽略缺失的阶段（可能掩盖真正的错误）
- 不如方案 A 明确

## 推荐方案

同时实现**方案 A 和方案 B**：

1. **方案 A** 提供正确的长期架构
2. **方案 B** 为任何未来的阶段跳过场景提供纵深防御

## 额外的弹性改进

### 阶段超时强制执行

每个阶段都应具有可配置的超时：

```typescript
const PHASE_TIMEOUTS: Record<string, number> = {
  scan: 5 * 60 * 1000,        // 5 分钟
  structure: 5 * 60 * 1000,
  parse: 30 * 60 * 1000,      // 30 分钟
  crossFile: 60 * 60 * 1000,  // 1 小时
  scopeResolution: 60 * 60 * 1000, // 1 小时
  communities: 10 * 60 * 1000, // 10 分钟
  processes: 10 * 60 * 1000,
};
```

对于同步阶段，使用工作线程（参见 [03-communities-phase-reliability.md](03-communities-phase-reliability.md)）。

### 阶段健康检查

为长时间运行的阶段添加心跳监控：

```typescript
class PhaseHealthMonitor {
  private lastHeartbeat = Date.now();
  private timeout: NodeJS.Timeout;
  
  constructor(phaseName: string, timeoutMs: number) {
    this.timeout = setInterval(() => {
      if (Date.now() - this.lastHeartbeat > timeoutMs) {
        throw new Error(`阶段 '${phaseName}' 似乎卡住 —— ${timeoutMs}ms 内没有心跳`);
      }
    }, timeoutMs / 2);
  }
  
  heartbeat() {
    this.lastHeartbeat = Date.now();
  }
  
  dispose() {
    clearInterval(this.timeout);
  }
}
```

### 优雅降级

如果非关键阶段失败或超时，流水线应继续处理可用数据：

```typescript
async function runPhaseWithFallback(phase, ctx, deps): Promise<PhaseOutput> {
  try {
    return await runPhaseWithTimeout(phase, ctx, deps);
  } catch (err) {
    logger.error(`阶段 '${phase.name}' 失败: ${err.message}`);
    if (phase.critical) {
      throw err; // 重新抛出关键阶段
    }
    return phase.emptyOutput; // 返回非关键阶段的空输出
  }
}
```

将阶段标记为关键/非关键：

```typescript
const phaseCriticality: Record<string, boolean> = {
  scan: true,
  structure: true,
  parse: true,
  crossFile: false,
  scopeResolution: false,
  communities: false,
  processes: false,
};
```
