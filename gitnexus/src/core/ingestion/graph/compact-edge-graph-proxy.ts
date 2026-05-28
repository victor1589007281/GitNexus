/**
 * `CompactEdgeGraphProxy` — a `KnowledgeGraph` wrapper that buffers
 * `addRelationship` calls into a `CompactEdgeStoreBuilder` instead of
 * immediately mutating the underlying graph.
 *
 * All read operations and `addNode` are delegated to the inner graph
 * so that callers (e.g. `processCalls`) can still query nodes that were
 * added by earlier pipeline phases.  Edges are accumulated in compact
 * typed-array form (~16–40 bytes/edge) and flushed to the real graph in
 * bulk at a caller-controlled boundary (e.g. after each topological level
 * in cross-file propagation).
 *
 * This cuts the memory peak of the cross-file phase by avoiding millions
 * of transient JS-object edges that would otherwise be held in
 * `KnowledgeGraph.relationships` until the phase ends.
 *
 * @module
 */

import type { GraphNode, GraphRelationship, RelationshipType } from 'gitnexus-shared';
import type { KnowledgeGraph } from '../../graph/types.js';
import {
  CompactEdgeStoreBuilder,
  relationshipTypeToKind,
  kindToRelationshipType,
  StringPool,
  type CompactEdgeMeta,
} from './compact-edge-store.js';
import type { CompactEdgeBatch } from './file-edge-sink.js';

/** Generate deterministic relationship IDs the same way `processCalls` does. */
function generateRelId(type: RelationshipType, sourceId: string, targetId: string): string {
  return `${type}:${sourceId}->${targetId}`;
}

export class CompactEdgeGraphProxy implements KnowledgeGraph {
  private readonly inner: KnowledgeGraph;
  private readonly builder: CompactEdgeStoreBuilder;
  private readonly reasonPool = new StringPool();
  private readonly reasonIds: (number | undefined)[] = [];

  constructor(inner: KnowledgeGraph) {
    this.inner = inner;
    this.builder = new CompactEdgeStoreBuilder();
  }

  /** Number of edges buffered in the compact store (not yet in `inner`). */
  get bufferedEdgeCount(): number {
    return this.builder.edgeCount;
  }

  // ─── Delegated read / node operations ───────────────────────────────────────

  get nodes(): GraphNode[] {
    return this.inner.nodes;
  }

  get relationships(): GraphRelationship[] {
    return this.inner.relationships;
  }

  get nodeCount(): number {
    return this.inner.nodeCount;
  }

  get relationshipCount(): number {
    return this.inner.relationshipCount;
  }

  iterNodes(): IterableIterator<GraphNode> {
    return this.inner.iterNodes();
  }

  iterRelationships(): IterableIterator<GraphRelationship> {
    return this.inner.iterRelationships();
  }

  iterRelationshipsByType(type: RelationshipType): IterableIterator<GraphRelationship> {
    return this.inner.iterRelationshipsByType(type);
  }

  forEachNode(fn: (node: GraphNode) => void): void {
    return this.inner.forEachNode(fn);
  }

  forEachRelationship(fn: (rel: GraphRelationship) => void): void {
    return this.inner.forEachRelationship(fn);
  }

  getNode(id: string): GraphNode | undefined {
    return this.inner.getNode(id);
  }

  addNode(node: GraphNode): void {
    return this.inner.addNode(node);
  }

  removeNode(nodeId: string): boolean {
    return this.inner.removeNode(nodeId);
  }

  removeNodesByFile(filePath: string): number {
    return this.inner.removeNodesByFile(filePath);
  }

  removeRelationship(relationshipId: string): boolean {
    return this.inner.removeRelationship(relationshipId);
  }

  // ─── Intercepted write ──────────────────────────────────────────────────────

  addRelationship(relationship: GraphRelationship): void {
    const kind = relationshipTypeToKind(relationship.type);

    const meta: CompactEdgeMeta | undefined =
      relationship.confidence !== undefined
        ? {
            line: 0,
            column: 0,
            confidence: relationship.confidence ?? 1,
          }
        : undefined;

    this.builder.addEdgeFromStrings(relationship.sourceId, relationship.targetId, kind, meta);

    // De-duplicate reason strings to keep memory compact.
    if (relationship.reason !== undefined && relationship.reason !== '') {
      this.reasonIds.push(this.reasonPool.intern(relationship.reason));
    } else {
      this.reasonIds.push(undefined);
    }
  }

  // ─── Extract / flush buffered edges ─────────────────────────────────────────

  /**
   * Extract the current compact edge store (plus deduplicated reasons)
   * without writing to the inner graph.  Resets the builder so new edges
   * can be accumulated.  Used by `cross-file-impl.ts` to spill batches to
   * `FileEdgeSink`.
   */
  takeStore(): {
    store: import('./compact-edge-store.js').CompactEdgeStore;
    reasonPool: readonly string[];
    reasonIds: readonly (number | undefined)[];
  } {
    const store = this.builder.finalize();
    const reasons = this.reasonIds.slice();
    this.reasonIds.length = 0;
    return { store, reasonPool: this.reasonPool.toArray(), reasonIds: reasons };
  }

  /**
   * Drain all buffered edges into the underlying `KnowledgeGraph`.
   * After flush the builder is reset and can accept new edges.
   */
  flush(): void {
    const store = this.builder.finalize();

    for (let i = 0; i < store.edgeCount; i++) {
      const sourceId = store.nodePool.resolve(store.sourceIds[i]!)!;
      const targetId = store.nodePool.resolve(store.targetIds[i]!)!;
      const kind = store.edgeKinds[i]! as import('./compact-edge-store.js').CompactEdgeKind;
      const type = kindToRelationshipType(kind);
      const meta = store.metadata[i];
      const reasonId = i < this.reasonIds.length ? this.reasonIds[i] : undefined;
      const reason = reasonId !== undefined ? this.reasonPool.resolve(reasonId) : undefined;

      this.inner.addRelationship({
        id: generateRelId(type, sourceId, targetId),
        sourceId,
        targetId,
        type,
        confidence: meta?.confidence ?? 1,
        reason: reason ?? '',
      });
    }

    // Reset reason accumulator.
    this.reasonIds.length = 0;
    // The builder was already reset by finalize().
  }

  /** Replay a batch (e.g. from `FileEdgeSink`) into the inner graph. */
  replayBatch(batch: CompactEdgeBatch): void {
    const nodePool = StringPool.fromArray(batch.nodePool);
    const reasonPool = batch.reasonPool ? StringPool.fromArray(batch.reasonPool) : undefined;

    for (let i = 0; i < batch.sourceIds.length; i++) {
      const sourceId = nodePool.resolve(batch.sourceIds[i]!)!;
      const targetId = nodePool.resolve(batch.targetIds[i]!)!;
      const kind = batch.edgeKinds[i]! as import('./compact-edge-store.js').CompactEdgeKind;
      const type = kindToRelationshipType(kind);
      const meta = batch.metadata[i];
      const reasonId = batch.reasonIds?.[i];
      const reason =
        reasonId !== undefined && reasonPool ? reasonPool.resolve(reasonId) : undefined;

      this.inner.addRelationship({
        id: generateRelId(type, sourceId, targetId),
        sourceId,
        targetId,
        type,
        confidence: meta?.confidence ?? 1,
        reason: reason ?? '',
      });
    }
  }
}
