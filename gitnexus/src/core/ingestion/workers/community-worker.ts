/**
 * Community Detection Worker
 *
 * Runs the Leiden algorithm in a dedicated worker thread so that
 * `worker.terminate()` can forcibly abort a pathological/hung computation.
 *
 * The main thread serializes the graphology graph into plain arrays,
 * posts them here, and we rebuild the graph and run leiden.detailed().
 */

import { parentPort } from 'node:worker_threads';
import Graph from 'graphology';
import type { AbstractGraph, Attributes } from 'graphology-types';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { dirname, resolve } from 'node:path';
import { importCompactGraph } from '../community/compact-graph-serializer.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);
const leidenPath = resolve(__dirname, '..', '..', '..', '..', 'vendor', 'leiden', 'index.cjs');
const _require = createRequire(import.meta.url);
const leiden: {
  detailed: (
    graph: unknown,
    options: Record<string, unknown>,
  ) => {
    communities: Record<string, number>;
    count: number;
    modularity: number;
  };
} = _require(leidenPath);

type GraphInstance = AbstractGraph<Attributes, Attributes, Attributes>;

interface LegacyWorkerInput {
  nodes: Array<{ id: string; attributes: Record<string, unknown> }>;
  edges: Array<{ source: string; target: string }>;
  options: {
    resolution: number;
    maxIterations: number;
    rngSeed: number;
  };
}

interface CompactWorkerInput {
  mode: 'compact';
  nodeIds: readonly string[];
  edgeBuffer: ArrayBuffer;
  edgeCount: number;
  nodeCount: number;
  options: {
    resolution: number;
    maxIterations: number;
    rngSeed: number;
  };
}

type WorkerInput = LegacyWorkerInput | CompactWorkerInput;

function createSeededRng(seed: number): () => number {
  let s = seed >>> 0;
  return () => {
    s = (s + 0x6d2b79f5) >>> 0;
    let t = Math.imul(s ^ (s >>> 15), 1 | s);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function isCompactInput(input: WorkerInput): input is CompactWorkerInput {
  return (input as CompactWorkerInput).mode === 'compact';
}

const port = parentPort;
if (port === null) {
  throw new Error('community-worker must run inside a Worker thread');
}

port.on('message', (input: WorkerInput) => {
  const GraphCtor = Graph as unknown as new (options: {
    type: string;
    allowSelfLoops: boolean;
  }) => GraphInstance;
  const graph = new GraphCtor({ type: 'undirected', allowSelfLoops: false });

  if (isCompactInput(input)) {
    const edgeArray = new Uint32Array(input.edgeBuffer);
    const { nodes, edges } = importCompactGraph(input.nodeIds, edgeArray);
    for (const node of nodes) {
      graph.addNode(node.id, node.attributes);
    }
    for (const edge of edges) {
      if (!graph.hasEdge(edge.source, edge.target)) {
        graph.addEdge(edge.source, edge.target, { weight: edge.weight });
      }
    }
  } else {
    for (const node of input.nodes) {
      graph.addNode(node.id, node.attributes);
    }
    for (const edge of input.edges) {
      if (!graph.hasEdge(edge.source, edge.target)) {
        graph.addEdge(edge.source, edge.target);
      }
    }
  }

  const result = leiden.detailed(graph, {
    resolution: input.options.resolution,
    maxIterations: input.options.maxIterations,
    rng: createSeededRng(input.options.rngSeed),
  });

  port!.postMessage({
    communities: result.communities,
    count: result.count,
    modularity: result.modularity,
  });
});
