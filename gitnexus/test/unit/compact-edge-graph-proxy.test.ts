import { describe, it, expect } from 'vitest';
import { createKnowledgeGraph } from '../../src/core/graph/graph.js';
import type { GraphNode, GraphRelationship } from 'gitnexus-shared';
import { CompactEdgeGraphProxy } from '../../src/core/ingestion/graph/compact-edge-graph-proxy.js';

function makeNode(id: string): GraphNode {
  return {
    id,
    label: 'FUNCTION',
    name: id,
    filePath: '/test.ts',
    language: 'typescript',
    startLine: 1,
    startColumn: 0,
    endLine: 1,
    endColumn: 10,
  };
}

function makeRel(
  type: GraphRelationship['type'],
  sourceId: string,
  targetId: string,
  reason?: string,
): GraphRelationship {
  return {
    id: `${type}:${sourceId}->${targetId}`,
    sourceId,
    targetId,
    type,
    confidence: 0.95,
    reason: reason ?? '',
  };
}

describe('CompactEdgeGraphProxy', () => {
  it('delegates reads to inner graph', () => {
    const inner = createKnowledgeGraph();
    const proxy = new CompactEdgeGraphProxy(inner);

    const node = makeNode('n1');
    inner.addNode(node);

    expect(proxy.getNode('n1')).toBe(node);
    expect(proxy.nodeCount).toBe(1);
    expect([...proxy.iterNodes()]).toContain(node);
  });

  it('buffers addRelationship without writing to inner graph immediately', () => {
    const inner = createKnowledgeGraph();
    const proxy = new CompactEdgeGraphProxy(inner);

    proxy.addRelationship(makeRel('CALLS', 'a', 'b'));
    expect(inner.relationshipCount).toBe(0);
    expect(proxy.bufferedEdgeCount).toBe(1);
  });

  it('flush writes all buffered edges to inner graph', () => {
    const inner = createKnowledgeGraph();
    const proxy = new CompactEdgeGraphProxy(inner);

    inner.addNode(makeNode('a'));
    inner.addNode(makeNode('b'));

    proxy.addRelationship(makeRel('CALLS', 'a', 'b', 'reason1'));
    proxy.addRelationship(makeRel('IMPORTS', 'a', 'b'));

    proxy.flush();

    expect(inner.relationshipCount).toBe(2);
    expect(proxy.bufferedEdgeCount).toBe(0);

    const rels = [...inner.iterRelationships()];
    expect(rels.map((r) => r.type).sort()).toEqual(['CALLS', 'IMPORTS']);
  });

  it('deduplicates reason strings across flush', () => {
    const inner = createKnowledgeGraph();
    const proxy = new CompactEdgeGraphProxy(inner);

    inner.addNode(makeNode('x'));
    inner.addNode(makeNode('y'));

    const sharedReason = 'shared-reason-text'.repeat(10);
    proxy.addRelationship(makeRel('CALLS', 'x', 'y', sharedReason));
    proxy.addRelationship(makeRel('IMPORTS', 'x', 'y', sharedReason));

    proxy.flush();

    const rels = [...inner.iterRelationships()];
    expect(rels[0]!.reason).toBe(sharedReason);
    expect(rels[1]!.reason).toBe(sharedReason);
  });

  it('handles undefined reason gracefully', () => {
    const inner = createKnowledgeGraph();
    const proxy = new CompactEdgeGraphProxy(inner);

    inner.addNode(makeNode('a'));
    inner.addNode(makeNode('b'));

    proxy.addRelationship(makeRel('CALLS', 'a', 'b', ''));
    proxy.flush();

    const rel = [...inner.iterRelationships()][0]!;
    expect(rel.reason).toBe('');
  });

  it('generates deterministic ids during flush', () => {
    const inner = createKnowledgeGraph();
    const proxy = new CompactEdgeGraphProxy(inner);

    inner.addNode(makeNode('a'));
    inner.addNode(makeNode('b'));

    proxy.addRelationship(makeRel('CALLS', 'a', 'b'));
    proxy.flush();

    const rel = [...inner.iterRelationships()][0]!;
    expect(rel.id).toBe('CALLS:a->b');
  });

  it('resets builder after flush and accepts new edges', () => {
    const inner = createKnowledgeGraph();
    const proxy = new CompactEdgeGraphProxy(inner);

    inner.addNode(makeNode('a'));
    inner.addNode(makeNode('b'));
    inner.addNode(makeNode('c'));

    proxy.addRelationship(makeRel('CALLS', 'a', 'b'));
    proxy.flush();
    expect(proxy.bufferedEdgeCount).toBe(0);

    proxy.addRelationship(makeRel('IMPORTS', 'b', 'c'));
    expect(proxy.bufferedEdgeCount).toBe(1);

    proxy.flush();
    expect(inner.relationshipCount).toBe(2);
  });

  it('delegates addNode and removeNode to inner graph', () => {
    const inner = createKnowledgeGraph();
    const proxy = new CompactEdgeGraphProxy(inner);

    const n = makeNode('n1');
    proxy.addNode(n);
    expect(inner.getNode('n1')).toBe(n);

    proxy.removeNode('n1');
    expect(inner.getNode('n1')).toBeUndefined();
  });
});
