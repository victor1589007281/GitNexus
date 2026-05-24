# Design: crossFile Phase Memory Optimization

## Problem

The `crossFile` phase builds all cross-file symbol relationships in memory before writing any output. For large repositories (Percona: ~21K C++ files), this causes an RSS memory peak that:

- Exceeded 24 GB heap limit (GC thrashing at ~23.2 GB RSS)
- Exceeded 32 GB heap limit (GC thrashing at ~26 GB RSS)
- Required 48 GB heap to avoid GC thrashing (stabilized at ~26 GB RSS)

The memory is held in the JavaScript heap as graph nodes and edges, with no opportunity for incremental persistence or garbage collection during the phase.

## Root Cause

`crossFile` phase (`pipeline-phases/cross-file.js` and `cross-file-impl.js`) accumulates:

1. `EXTENDS` edges for inheritance relationships
2. `IMPORTS` edges for cross-file imports
3. Symbol lookup tables for cross-file resolution

All of these are buffered in the `KnowledgeGraph` object in memory. The graph grows monotonically throughout the phase and is only persisted to LadybugDB at the very end of `runFullAnalysis`.

## Proposed Solutions

### Option A: Streaming Edge Persistence (Recommended)

Instead of buffering all edges in the graph object, write edges to LadybugDB (or a temporary on-disk structure) as they are discovered.

**Implementation**:

```typescript
// In cross-file-impl.ts
class StreamingCrossFileResolver {
  private edgeBuffer: CrossFileEdge[] = [];
  private readonly BATCH_SIZE = 10_000;
  private readonly tempDb: TemporaryEdgeStore;

  async emitEdge(edge: CrossFileEdge): Promise<void> {
    this.edgeBuffer.push(edge);
    if (this.edgeBuffer.length >= this.BATCH_SIZE) {
      await this.flushBuffer();
    }
  }

  private async flushBuffer(): Promise<void> {
    await this.tempDb.insertEdges(this.edgeBuffer);
    this.edgeBuffer.length = 0; // clear without reallocating
  }

  async finalize(): Promise<void> {
    if (this.edgeBuffer.length > 0) {
      await this.flushBuffer();
    }
    // Stream edges back into graph in chunks
    for await (const chunk of this.tempDb.iterateEdges(CHUNK_SIZE)) {
      for (const edge of chunk) {
        graph.addRelationship(edge);
      }
    }
  }
}
```

**Pros**:
- Dramatically reduces peak heap usage
- Enables indexing of arbitrarily large repositories (memory bounded by chunk size)
- Minimal changes to algorithm logic

**Cons**:
- Requires temporary storage mechanism
- Adds I/O overhead
- Need to handle crash recovery for temp storage

### Option B: Incremental Cross-File Resolution

Process files in batches (e.g., 1000 files at a time), resolve cross-file relationships for each batch, write results, then clear the batch's intermediate data.

**Implementation**:

```typescript
const BATCH_SIZE = 1_000;
const files = scannedFiles.filter(f => isCodeFile(f));

for (let i = 0; i < files.length; i += BATCH_SIZE) {
  const batch = files.slice(i, i + BATCH_SIZE);
  const batchRelationships = await resolveCrossFileBatch(batch, graph);
  
  // Write batch results immediately
  for (const rel of batchRelationships) {
    graph.addRelationship(rel);
  }
  
  // Force GC hint between batches
  if (global.gc) {
    global.gc();
  }
  
  onProgress({
    phase: 'crossFile',
    percent: Math.round((i / files.length) * 100),
    message: `Cross-file resolution: ${i}-${i + batch.length}/${files.length}`,
  });
}
```

**Pros**:
- Simpler than full streaming
- Keeps data in graph (no temp storage needed)
- Natural progress reporting points

**Cons**:
- Less memory reduction than streaming (graph still accumulates final edges)
- Cross-file references between batches may require two-pass processing

### Option C: Memory-Mapped Graph Storage

Replace the in-memory `KnowledgeGraph` adjacency list with a memory-mapped or off-heap data structure for edges.

**Pros**:
- Transparent to calling code
- No algorithm changes needed

**Cons**:
- Major architectural change
- Performance impact on graph traversal
- Requires native module or WASM

## Recommendation

Implement **Option A (Streaming Edge Persistence)** with a SQLite-backed temporary edge store. SQLite is already used in the codebase (parse cache, embeddings), so it doesn't introduce new dependencies. The temporary DB can be placed in `/tmp` or the `.gitnexus/` directory and cleaned up on success.

For repositories with <5K files, keep the current in-memory path as a fast path.

## Heap Calculation Fix

Update `calcHeapMB()` in the calling orchestrator to account for crossFile memory:

```typescript
// Current calculation (from claude-go/pkg/codeintel/mcp_transport.go)
// default + (fileCount/1000)*per1K + (sourceMB/100)*per100MB

// Proposed addition for C/C++ repositories:
const cppMultiplier = lang === 'cpp' || lang === 'c' ? 1.5 : 1.0;
const crossFileMB = (fileCount / 1000) * 512 * cppMultiplier; // 512MB per 1K C++ files for crossFile
```

Percona with 21K files would get: `21 * 512 * 1.5 = 16,128 MB` additional headroom for crossFile alone.
