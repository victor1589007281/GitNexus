# Design: scopeResolution Phase Performance Optimization

## Problem

The `scopeResolution` phase for C/C++ repositories with ~21K files exhibits pathological performance characteristics:

- **79 minutes of pure CPU computation** with zero log output
- **No progress visibility** — production mode logs nothing until completion
- **Synchronous monolithic execution** — all sub-phases run in a single event loop block
- Memory stable at ~26 GB (with 48 GB heap), so this is CPU-bound, not memory-bound

The phase was killed after 118 minutes total because it appeared to be hung.

## Root Cause Analysis

`runScopeResolution()` in `scope-resolution/pipeline/run.js` executes the following synchronous steps:

1. `extractParsedFile()` — file extraction (parallelizable, produces warnings)
2. `finalizeScopeModel()` — builds workspace-wide indexes
3. `preEmitInheritanceEdges()` — iterates over all reference sites
4. `buildMro()` + `buildExtendsOnlyMro()` — method resolution order
5. `propagateImportedReturnTypes()` — SCC-ordered cross-file type propagation
6. `resolveReferenceSites()` — **the bottleneck**: millions of 7-step lookups
7. `emitReceiverBoundCalls()` — edge emission for receiver-bound calls
8. `emitFreeCallFallback()` — edge emission for free calls
9. `emitReferencesViaLookup()` — edge emission for references
10. `emitImportEdges()` — edge emission for imports

Steps 6-9 are the most expensive. `resolveReferenceSites()` iterates over `scopes.referenceSites` (potentially millions of sites) and for each performs `lookupCore()` which does:
- Lexical scope-chain walk (O(depth) per lookup)
- Type-binding / MRO walk
- Evidence composition and ranking

With 21K C++ files producing ~5M reference sites at ~0.5ms per lookup, this alone is ~40+ minutes. The subsequent emit phases iterate over all resolved references again.

## Proposed Solutions

### Option A: Per-File Streaming Scope Resolution (Recommended)

Instead of processing all files in a single monolithic pass, stream files through the pipeline in batches:

```typescript
// In scope-resolution/pipeline/phase.ts
const BATCH_SIZE = 500;
const fileBatches = chunk(files, BATCH_SIZE);

for (const batch of fileBatches) {
  // Step 1: Extract batch
  const parsedFiles = batch.map(f => extractParsedFile(...));
  
  // Step 2: Finalize batch scope model
  const batchIndexes = finalizeScopeModel(parsedFiles, ...);
  
  // Step 3: Resolve references for batch
  const batchRefs = resolveReferenceSites(batchIndexes, ...);
  
  // Step 4: Emit edges immediately
  emitReferencesViaLookup(graph, batchIndexes, batchRefs, ...);
  emitImportEdges(graph, batchIndexes, ...);
  
  // Step 5: Clear batch data to free memory
  parsedFiles.length = 0;
  batchIndexes.bindings.clear();
  
  onProgress({
    phase: 'scopeResolution',
    percent: Math.round((processedFiles / totalFiles) * 100),
    message: `Scope resolution: ${processedFiles}/${totalFiles} files`,
  });
}
```

**Challenges**:
- Cross-file references (imports, type bindings) require two-pass processing:
  - Pass 1: Build symbol indexes for all files (can be batched)
  - Pass 2: Resolve cross-file references using the complete index

**Two-pass implementation**:

```typescript
// Pass 1: Build indexes (batched, streaming)
const globalIndex = new StreamingSymbolIndex();
for (const batch of fileBatches) {
  const parsed = extractParsedFile(batch);
  const indexes = finalizeScopeModel(parsed);
  await globalIndex.merge(indexes);
}

// Pass 2: Resolve references (batched, streaming)
for (const batch of fileBatches) {
  const parsed = extractParsedFile(batch);
  const indexes = finalizeScopeModel(parsed);
  const refs = resolveReferenceSites(indexes, { globalIndex });
  emitReferencesViaLookup(graph, indexes, refs, ...);
}
```

**Pros**:
- Memory bounded by batch size
- Natural progress reporting
- Can resume from checkpoint if interrupted

**Cons**:
- Requires two passes over all files (extract+finalize twice, or cache parsed files)
- More complex orchestration

### Option B: Async Yield Points in Synchronous Phases

Add `await` yield points within the synchronous loops to allow the event loop to process progress callbacks:

```typescript
// In resolve-references.ts
export async function resolveReferenceSitesAsync(input) {
  const { scopes } = input;
  const BATCH_SIZE = 10_000;
  
  for (let i = 0; i < scopes.referenceSites.length; i += BATCH_SIZE) {
    const batch = scopes.referenceSites.slice(i, i + BATCH_SIZE);
    for (const site of batch) {
      const resolutions = lookupForSite(site, ...);
      // ... process resolutions
    }
    
    // Yield to event loop every batch
    await new Promise(resolve => setImmediate(resolve));
    
    if (onProgress) {
      onProgress({
        phase: 'scopeResolution:resolve',
        percent: Math.round((i / scopes.referenceSites.length) * 100),
      });
    }
  }
}
```

**Pros**:
- Minimal algorithm changes
- Immediate progress visibility
- Prevents event loop blocking

**Cons**:
- Does not reduce memory usage
- Does not reduce total CPU time
- May slow down execution slightly due to yield overhead

### Option C: Worker Pool for Reference Resolution

Move `resolveReferenceSites()` and emit phases to worker threads, partitioning reference sites by source file:

```typescript
// Main thread
const workerPool = new WorkerPool(os.cpus().length - 1);
const fileGroups = partitionByFile(scopes.referenceSites);

const results = await Promise.all(
  fileGroups.map(group => 
    workerPool.run('resolveReferences', { 
      sites: group, 
      registrySnapshot: serializeRegistries(classRegistry, methodRegistry, fieldRegistry)
    })
  )
);

// Merge results back to main thread
for (const result of results) {
  emitReferencesViaLookup(graph, scopes, result.referenceIndex, nodeLookup);
}
```

**Pros**:
- Parallelizes CPU-bound work
- Scales with CPU cores
- Main thread remains responsive

**Cons**:
- Requires serializing/deserializing large registry data to workers
- Complex error handling
- May exceed memory if each worker loads full registries

### Option D: Lookup Memoization and Index Optimization

Optimize `lookupCore()` performance:

1. **Memoize scope-chain lookups**: Cache `scopeChain.get(name)` results in a trie or hash map
2. **Pre-compute MRO ancestry sets**: Instead of walking MRO per lookup, pre-compute `ancestors(defId)` as a `Set`
3. **Batch rank candidates**: Use a faster sorting algorithm or early termination for ranking

```typescript
// Pre-computed MRO cache
const mroCache = new Map<DefId, Set<DefId>>();
for (const [defId, ancestors] of mroByDefId) {
  mroCache.set(defId, new Set(ancestors));
}

// In lookupCore, use Set.has() instead of array iteration
function isInMRO(defId: DefId, target: DefId): boolean {
  return mroCache.get(defId)?.has(target) ?? false;
}
```

**Pros**:
- Pure algorithmic improvement
- No architectural changes
- Benefits all repository sizes

**Cons**:
- Requires profiling to identify actual hot paths
- May increase memory for caches

## Recommendation

Implement **Option B (Async Yield Points)** as an immediate fix for observability, followed by **Option A (Per-File Streaming)** as the medium-term solution.

**Immediate (B)**: Convert `runScopeResolution()` to async with `setImmediate` yield points every 10K reference sites. Add granular progress callbacks for each sub-phase.

**Medium-term (A)**: Refactor to two-pass streaming batch processing. First pass builds a global symbol index; second pass resolves references in batches and emits edges immediately.

## Observability Requirements

Every sub-phase must log its timing and throughput:

```
[scope-resolution] Phase 1/6: extractParsedFile — 21,032 files in 2,847s (7.4 files/s)
[scope-resolution] Phase 2/6: finalizeScopeModel — 1,245,678 scopes in 184s
[scope-resolution] Phase 3/6: resolveReferenceSites — 5,432,109 sites in 2,341s (2,320 sites/s)
[scope-resolution] Phase 4/6: emitReceiverBoundCalls — 890,123 edges in 67s
[scope-resolution] Phase 5/6: emitFreeCallFallback — 234,567 edges in 23s
[scope-resolution] Phase 6/6: emitReferencesViaLookup — 3,456,789 edges in 456s
```

This data will enable data-driven optimization decisions.
