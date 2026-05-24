# Design: Progress Reporting for Synchronous Phases

## Problem

Multiple pipeline phases (`scopeResolution`, `communities`, potentially `crossFile`) execute long-running synchronous computations that block the JavaScript event loop. This causes two UX problems:

1. **No progress updates**: The progress bar freezes at the last reported percentage for tens of minutes
2. **No log output**: Production mode produces no logs during synchronous execution, making it impossible to distinguish between slow progress and a hang

### Observed Behavior

During Percona indexing:
- `scopeResolution` file extraction produced logs for 39 minutes
- After that, **79 minutes of absolute silence** — no progress bar updates, no logs, no heartbeat
- The only observable signal was 100% CPU usage in `top`

## Root Cause

JavaScript's single-threaded event loop means synchronous code cannot:
- Process `setTimeout`/`setInterval` callbacks for progress updates
- Write to stdout/stderr for logging
- Handle incoming signals or messages

The `scopeResolution` phase executes entirely synchronously:

```typescript
// In scope-resolution/pipeline/run.js
export function runScopeResolution(input, provider) {
    // All of these are synchronous:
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

## Proposed Solutions

### Option A: Periodic setImmediate Yielding (Recommended)

Refactor synchronous loops to yield control periodically using `setImmediate`:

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
    
    // resolveReferenceSites with yielding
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
    
    // ... emit phases with similar yielding ...
}

function yieldControl(): Promise<void> {
    return new Promise(resolve => setImmediate(resolve));
}
```

**Pros**:
- Minimal architectural changes
- Immediate progress visibility
- Allows logging and signal handling
- Can be applied incrementally to each sub-phase

**Cons**:
- Slight overhead from yielding (typically <1%)
- Requires converting synchronous functions to async
- Need to ensure no code depends on synchronous execution

### Option B: Worker Thread Progress Messages

Move synchronous computation to a Worker thread that posts progress messages:

```typescript
// main thread
const worker = new Worker('./scope-resolution-worker.js');
worker.postMessage({ files, provider, repoPath });

worker.on('message', (msg) => {
    if (msg.type === 'progress') {
        onProgress(msg.phase, msg.percent, msg.message);
    } else if (msg.type === 'complete') {
        resolve(msg.result);
    }
});

// worker thread
parentPort.on('message', async (input) => {
    const result = await runScopeResolution(input, (progress) => {
        parentPort.postMessage({ type: 'progress', ...progress });
    });
    parentPort.postMessage({ type: 'complete', result });
});
```

**Pros**:
- True parallelism — doesn't block main thread at all
- Progress messages are natural in worker architecture
- Main thread remains fully responsive

**Cons**:
- Requires serializing graph data to worker
- Complex error handling across thread boundary
- More engineering effort than Option A

### Option C: Streaming Logger in Synchronous Code

Use a synchronous logger that bypasses the event loop:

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

**Pros**:
- Works within synchronous code without yielding
- Minimal changes to algorithm code
- Provides observability immediately

**Cons**:
- Does not solve progress bar freezing
- Synchronous I/O may slow down computation
- Only solves logging, not general event loop blocking

### Option D: Sub-Phase Decomposition

Break `scopeResolution` into multiple pipeline phases, each with its own progress reporting:

```typescript
const scopeResolutionPhases = [
    { name: 'scopeExtract', deps: ['parse'], execute: extractScopeFiles },
    { name: 'scopeFinalize', deps: ['scopeExtract'], execute: finalizeScopes },
    { name: 'scopeResolve', deps: ['scopeFinalize'], execute: resolveReferences },
    { name: 'scopeEmit', deps: ['scopeResolve'], execute: emitScopeEdges },
];
```

**Pros**:
- Each sub-phase gets its own progress bar segment
- Natural checkpointing between sub-phases
- Can skip individual sub-phases if needed

**Cons**:
- Major pipeline restructuring
- Need to manage intermediate state between sub-phases
- May increase total runtime due to overhead

## Recommendation

**Immediate**: Implement **Option C (Streaming Logger)** for all synchronous phases. This is a 2-hour fix that provides immediate observability.

**Short-term**: Implement **Option A (setImmediate Yielding)** for the `scopeResolution` phase. Convert `runScopeResolution` to async with yield points every 10K reference sites.

**Medium-term**: Evaluate **Option B (Worker Threads)** for the most CPU-intensive phases (`scopeResolution`, `communities`).

## Implementation: Sync Logger

Add a sync logger utility:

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

Use it in `runScopeResolution`:

```typescript
export function runScopeResolution(input, provider) {
    syncLog('scopeResolution', 'Starting file extraction');
    // ... extract files ...
    syncLog('scopeResolution', `Extracted ${parsedFiles.length} files`);
    
    syncLog('scopeResolution', 'Starting finalizeScopeModel');
    const finalized = finalizeScopeModel(parsedFiles, ...);
    syncLog('scopeResolution', 'finalizeScopeModel complete');
    
    syncLog('scopeResolution', `Starting resolveReferenceSites (${finalized.referenceSites.length} sites)`);
    const { referenceIndex } = resolveReferenceSites(...);
    syncLog('scopeResolution', `resolveReferenceSites complete (${referenceIndex.bySourceScope.size} sources)`);
    
    // ... etc ...
}
```

## Implementation: Async Yielding

Convert `runScopeResolution` to async:

```typescript
export async function runScopeResolution(input, provider) {
    // File extraction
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
    
    // Reference resolution with yielding
    const sites = finalized.referenceSites;
    const BATCH_SIZE = 10_000;
    for (let i = 0; i < sites.length; i += BATCH_SIZE) {
        const batch = sites.slice(i, i + BATCH_SIZE);
        for (const site of batch) {
            // ... resolve site ...
        }
        await new Promise(r => setImmediate(r));
        if (input.onProgress) {
            input.onProgress({ 
                phase: 'scopeResolution:resolve', 
                percent: 20 + (i / sites.length) * 50 
            });
        }
    }
    
    // ... emit phases with similar pattern ...
}
```
