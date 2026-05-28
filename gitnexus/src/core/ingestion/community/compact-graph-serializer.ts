/**
 * CompactGraphSerializer — TypedArray-based graph serialization for Worker transfer.
 *
 * Replaces JSON arrays (~40 bytes per edge with object overhead) with
 * packed Uint32Array (~12 bytes per edge).  For a 1M-edge graph this
 * cuts transfer size from ~40 MB to ~12 MB and avoids structured-clone
 * overhead for large object arrays.
 *
 * @module
 */

import type { AbstractGraph, Attributes } from 'graphology-types';

type GraphInstance = AbstractGraph<Attributes, Attributes, Attributes>;

export interface CompactGraphData {
  /** Node ID strings (only channel that carries strings). */
  readonly nodeIds: readonly string[];
  /** Packed edges: [sourceIdx, targetIdx, weight] × edgeCount. */
  readonly edgeBuffer: Uint32Array;
  readonly edgeCount: number;
  readonly nodeCount: number;
}

export interface CompactGraphMessage {
  readonly mode: 'compact';
  readonly nodeIds: readonly string[];
  readonly edgeBuffer: ArrayBuffer;
  readonly edgeCount: number;
  readonly nodeCount: number;
  readonly options: Record<string, unknown>;
}

/** Serialize a graphology graph into compact binary form. */
export function serializeGraphCompact(graph: GraphInstance): CompactGraphData {
  const nodeCount = graph.order;
  const edgeCount = graph.size;

  const nodeIds: string[] = [];
  const nodeToIdx = new Map<string, number>();
  let nextIdx = 0;

  graph.forEachNode((node) => {
    nodeToIdx.set(node, nextIdx);
    nodeIds.push(node);
    nextIdx++;
  });

  const edgeBuffer = new Uint32Array(edgeCount * 3);
  let idx = 0;
  graph.forEachEdge((_edge, _attr, source, target) => {
    edgeBuffer[idx++] = nodeToIdx.get(source)!;
    edgeBuffer[idx++] = nodeToIdx.get(target)!;
    edgeBuffer[idx++] = (graph.getEdgeAttribute(_edge, 'weight') as number | undefined) ?? 1;
  });

  return { nodeIds, edgeBuffer, edgeCount, nodeCount };
}

/** Build a CompactGraphMessage suitable for worker.postMessage with transferList. */
export function buildCompactWorkerMessage(
  graphData: CompactGraphData,
  options: Record<string, unknown>,
): { message: CompactGraphMessage; transferList: ArrayBuffer[] } {
  return {
    message: {
      mode: 'compact',
      nodeIds: graphData.nodeIds,
      edgeBuffer: graphData.edgeBuffer.buffer as ArrayBuffer,
      edgeCount: graphData.edgeCount,
      nodeCount: graphData.nodeCount,
      options,
    },
    transferList: [graphData.edgeBuffer.buffer as ArrayBuffer],
  };
}

/** Rebuild a graphology graph from compact binary data inside a Worker. */
export function importCompactGraph(
  nodeIds: readonly string[],
  edgeBuffer: Uint32Array,
): {
  nodes: Array<{ id: string; attributes: Record<string, unknown> }>;
  edges: Array<{ source: string; target: string; weight: number }>;
} {
  const nodes = nodeIds.map((id) => ({ id, attributes: {} as Record<string, unknown> }));
  const edges: Array<{ source: string; target: string; weight: number }> = [];

  for (let i = 0; i < edgeBuffer.length; i += 3) {
    edges.push({
      source: nodeIds[edgeBuffer[i]!]!,
      target: nodeIds[edgeBuffer[i + 1]!]!,
      weight: edgeBuffer[i + 2]!,
    });
  }

  return { nodes, edges };
}
