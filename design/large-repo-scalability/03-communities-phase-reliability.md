# Design: communities Phase Timeout and Reliability

## Problem

The `communitiesPhase` uses `leiden.detailed()` from `graphology-communities-leiden` to detect communities in the knowledge graph. For large graphs (produced by indexing large repositories), this exhibits two critical failures:

1. **Uninterruptible synchronous execution**: `leiden.detailed()` is CPU-bound synchronous code. `Promise.race()` with a timeout **cannot interrupt it** because the JavaScript event loop is blocked.
2. **Infinite execution on large graphs**: On graphs with hundreds of thousands of nodes and millions of edges, the Leiden algorithm may run indefinitely or for hours.

### Current Broken Code

```javascript
// community-processor.js (lines 96-106)
const LEIDEN_TIMEOUT_MS = 60_000;
details = await Promise.race([
    Promise.resolve(leiden.detailed(graph, { ... })),
    new Promise((_, reject) => setTimeout(() => reject(new Error('Leiden timeout')), LEIDEN_TIMEOUT_MS)),
]);
```

This code is **fundamentally broken**: `Promise.race` only affects which promise's resolution is returned. It does not and cannot interrupt the synchronous execution of `leiden.detailed()`.

## Impact

- Percona indexing with `--index-only` still attempts communities phase unless `GITNEXUS_SKIP_GRAPH_PHASES=1` is set
- The process becomes permanently stuck at 100% CPU with no way to recover
- This blocks CI pipelines and automated indexing workflows

## Proposed Solutions

### Option A: Worker Thread with Termination (Recommended)

Move the Leiden computation to a dedicated Worker thread that can be forcibly terminated:

```typescript
// community-processor.ts
import { Worker } from 'worker_threads';

const LEIDEN_TIMEOUT_MS = 120_000;

export async function detectCommunities(graph: Graph): Promise<CommunityResult> {
  return new Promise((resolve, reject) => {
    const worker = new Worker('./community-worker.js', {
      workerData: { graph: serializeGraphForWorker(graph) }
    });
    
    const timeout = setTimeout(() => {
      worker.terminate();
      reject(new Error(`Leiden algorithm exceeded ${LEIDEN_TIMEOUT_MS}ms timeout`));
    }, LEIDEN_TIMEOUT_MS);
    
    worker.on('message', (result) => {
      clearTimeout(timeout);
      resolve(result);
    });
    
    worker.on('error', (err) => {
      clearTimeout(timeout);
      reject(err);
    });
    
    worker.on('exit', (code) => {
      clearTimeout(timeout);
      if (code !== 0) {
        reject(new Error(`Community worker exited with code ${code}`));
      }
    });
  });
}
```

**Pros**:
- True timeout enforcement via `worker.terminate()`
- Does not block the main event loop
- CPU-intensive work runs on a separate core
- Clean failure path when timeout expires

**Cons**:
- Requires serializing the graph to send to worker
- Adds worker thread overhead
- Need to handle worker crash recovery

### Option B: Async Leiden Implementation

Replace `graphology-communities-leiden` with an asynchronous implementation that yields control periodically:

```typescript
async function leidenAsync(graph, options) {
  const communities = new Map();
  const nodes = Array.from(graph.nodes());
  const BATCH_SIZE = 1000;
  
  // Phase 1: Local moving (async batched)
  let changed = true;
  while (changed) {
    changed = false;
    for (let i = 0; i < nodes.length; i += BATCH_SIZE) {
      const batch = nodes.slice(i, i + BATCH_SIZE);
      for (const node of batch) {
        const bestCommunity = findBestCommunity(node, communities, graph);
        if (communities.get(node) !== bestCommunity) {
          communities.set(node, bestCommunity);
          changed = true;
        }
      }
      // Yield control every batch
      await new Promise(resolve => setImmediate(resolve));
    }
  }
  
  return communities;
}
```

**Pros**:
- Native async/await timeout support
- No worker thread complexity
- Progress can be reported

**Cons**:
- Requires implementing Leiden algorithm from scratch
- Risk of subtle algorithmic differences
- Significant engineering effort

### Option C: Graph Sampling + Approximation

For very large graphs, run community detection on a sampled subgraph:

```typescript
function detectCommunitiesWithSampling(graph, maxNodes = 100_000) {
  if (graph.nodeCount <= maxNodes) {
    return leiden.detailed(graph, options);
  }
  
  // Sample nodes using reservoir sampling or degree-based selection
  const sampledNodes = sampleNodes(graph, maxNodes);
  const subgraph = graph.subgraph(sampledNodes);
  
  // Detect communities on subgraph
  const subCommunities = leiden.detailed(subgraph, options);
  
  // Map non-sampled nodes to nearest sampled node community
  return propagateCommunities(graph, subCommunities);
}
```

**Pros**:
- Bounded execution time regardless of graph size
- Uses existing proven Leiden implementation
- Approximation quality acceptable for very large graphs

**Cons**:
- Approximate results (communities may be less accurate)
- Requires designing sampling strategy
- May miss small but important communities

### Option D: Skip Communities for Large Graphs (Immediate Mitigation)

Automatically skip the communities phase when the graph exceeds a threshold:

```typescript
const MAX_COMMUNITY_GRAPH_NODES = 200_000;
const MAX_COMMUNITY_GRAPH_EDGES = 1_000_000;

if (graph.nodeCount > MAX_COMMUNITY_GRAPH_NODES || 
    graph.edgeCount > MAX_COMMUNITY_GRAPH_EDGES) {
  logger.warn(`Graph too large for community detection (${graph.nodeCount} nodes, ${graph.edgeCount} edges). Skipping communities phase.`);
  return { communities: new Map(), stats: { skipped: true } };
}
```

**Pros**:
- Immediate fix with no external dependencies
- Predictable behavior
- Fails safe instead of hanging

**Cons**:
- Loses community data for large repos
- Not a true solution

## Recommendation

**Immediate**: Implement **Option D** as a failsafe. Add the threshold check to `communitiesPhase.execute()` before calling the Leiden algorithm.

**Short-term**: Implement **Option A (Worker Thread with Termination)**. This provides true timeout enforcement while preserving full algorithm accuracy.

**Long-term**: Evaluate **Option C (Graph Sampling)** for repositories where community detection is desired but the graph is too large for exact computation.

## Implementation Notes for Option A

The worker thread approach requires serializing the graph. Consider:

1. Use `graphology` built-in serialization (`graph.export()`)
2. Or pass the graph's adjacency list as a compact binary format
3. The worker should return only the community assignments (nodeId -> communityId), not the full graph

Example worker code:

```typescript
// community-worker.ts
import { parentPort, workerData } from 'worker_threads';
import { Graph } from 'graphology';
import { detailed as leidenDetailed } from 'graphology-communities-leiden';

const { adjacencyList, nodeCount } = workerData;
const graph = new Graph();
// ... reconstruct graph from adjacencyList

const communities = leidenDetailed(graph, {
  resolution: 1.0,
  randomWalk: true,
});

parentPort?.postMessage({
  communities: Array.from(communities.entries()),
  stats: {
    totalCommunities: new Set(communities.values()).size,
    modularity: /* compute modularity */,
  },
});
```
