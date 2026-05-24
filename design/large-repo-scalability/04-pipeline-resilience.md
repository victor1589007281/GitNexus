# Design: Pipeline Configuration Consistency and Resilience

## Problem

The pipeline supports skipping phases via environment variables (`GITNEXUS_SKIP_GRAPH_PHASES` and `GITNEXUS_SKIP_SCOPE_RESOLUTION`), but this configuration is not consistently applied throughout the pipeline lifecycle:

### Bug 1: Phase Skipping vs Result Extraction Mismatch

`buildPhaseList()` checks both `options.skipGraphPhases` and `process.env.GITNEXUS_SKIP_GRAPH_PHASES`:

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

But `runPipelineFromRepo()` only checks `options.skipGraphPhases` when extracting results:

```typescript
if (!options?.skipGraphPhases) {
    communityResult = getPhaseOutput(results, 'communities').communityResult;
    processResult = getPhaseOutput(results, 'processes').processResult;
}
```

**Result**: When `GITNEXUS_SKIP_GRAPH_PHASES=1` is set but `options.skipGraphPhases` is undefined, the phases are correctly skipped during execution, but the result extraction crashes with:

```
Error: Phase 'communities' not found in resolved dependencies
```

### Bug 2: Missing skipScopeResolution in Result Extraction

Similarly, if `scopeResolution` is skipped via `GITNEXUS_SKIP_SCOPE_RESOLUTION=1`, any downstream code that expects `scopeResolution` output will crash.

## Impact

- Environment-variable-based phase skipping is **broken** for graph phases
- Users cannot reliably skip phases via environment variables
- The workaround is to pass `skipGraphPhases: true` in the options object, but CLI users don't have this control

## Proposed Solutions

### Option A: Centralized Phase Configuration (Recommended)

Create a single source of truth for phase configuration that is used by both `buildPhaseList()` and `runPipelineFromRepo()`:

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

Then update both `buildPhaseList()` and `runPipelineFromRepo()`:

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
    // ... run pipeline ...
    
    if (!config.skipGraphPhases) {
        communityResult = getPhaseOutput(results, 'communities').communityResult;
        processResult = getPhaseOutput(results, 'processes').processResult;
    }
};
```

**Pros**:
- Single source of truth
- Eliminates entire class of consistency bugs
- Easy to add new phase skip flags
- Testable in isolation

**Cons**:
- Requires refactoring existing code
- Need to update all callers

### Option B: Defensive Result Extraction

Instead of assuming phases exist, make `getPhaseOutput()` return `undefined` for missing phases:

```typescript
export function getPhaseOutput(results: PhaseResults, phaseName: string): PhaseOutput | undefined {
    const result = results[phaseName];
    if (result === undefined) {
        return undefined;
    }
    return result;
}
```

Then update callers to handle `undefined`:

```typescript
const communitiesOutput = getPhaseOutput(results, 'communities');
const communityResult = communitiesOutput?.communityResult;
```

**Pros**:
- Defensive programming — works regardless of why a phase is missing
- Minimal changes to existing code
- Backward compatible

**Cons**:
- Silently ignores missing phases (may mask real bugs)
- Less explicit than Option A

## Recommendation

Implement **both Option A and Option B**:

1. **Option A** provides the correct long-term architecture
2. **Option B** provides defense-in-depth for any future phase skip scenarios

## Additional Resilience Improvements

### Phase Timeout Enforcement

Each phase should have a configurable timeout:

```typescript
const PHASE_TIMEOUTS: Record<string, number> = {
  scan: 5 * 60 * 1000,        // 5 minutes
  structure: 5 * 60 * 1000,
  parse: 30 * 60 * 1000,      // 30 minutes
  crossFile: 60 * 60 * 1000,  // 1 hour
  scopeResolution: 60 * 60 * 1000, // 1 hour
  communities: 10 * 60 * 1000, // 10 minutes
  processes: 10 * 60 * 1000,
};
```

For synchronous phases, use worker threads (see [03-communities-phase-reliability.md](03-communities-phase-reliability.md)).

### Phase Health Checks

Add heartbeat monitoring for long-running phases:

```typescript
class PhaseHealthMonitor {
  private lastHeartbeat = Date.now();
  private timeout: NodeJS.Timeout;
  
  constructor(phaseName: string, timeoutMs: number) {
    this.timeout = setInterval(() => {
      if (Date.now() - this.lastHeartbeat > timeoutMs) {
        throw new Error(`Phase '${phaseName}' appears stuck — no heartbeat for ${timeoutMs}ms`);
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

### Graceful Degradation

If a non-critical phase fails or times out, the pipeline should continue with available data:

```typescript
async function runPhaseWithFallback(phase, ctx, deps): Promise<PhaseOutput> {
  try {
    return await runPhaseWithTimeout(phase, ctx, deps);
  } catch (err) {
    logger.error(`Phase '${phase.name}' failed: ${err.message}`);
    if (phase.critical) {
      throw err; // Re-throw for critical phases
    }
    return phase.emptyOutput; // Return empty output for non-critical phases
  }
}
```

Mark phases as critical/non-critical:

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
