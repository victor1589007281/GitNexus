import { describe, it, expect } from 'vitest';
import {
  CompactEdgeStoreBuilder,
  CsrEdgeView,
  StringPool,
  relationshipTypeToKind,
  kindToRelationshipType,
  CompactEdgeKind,
} from '../../src/core/ingestion/graph/compact-edge-store.js';

describe('CompactEdgeStore', () => {
  describe('StringPool', () => {
    it('interns and resolves strings', () => {
      const pool = new StringPool();
      const idA = pool.intern('alpha');
      const idB = pool.intern('beta');
      const idA2 = pool.intern('alpha');

      expect(idA).toBe(idA2);
      expect(idB).not.toBe(idA);
      expect(pool.resolve(idA)).toBe('alpha');
      expect(pool.resolve(idB)).toBe('beta');
      expect(pool.size).toBe(2);
    });

    it('round-trips through toArray / fromArray', () => {
      const pool = new StringPool();
      pool.intern('x');
      pool.intern('y');

      const restored = StringPool.fromArray(pool.toArray());
      expect(restored.size).toBe(2);
      expect(restored.resolve(0)).toBe('x');
      expect(restored.resolve(1)).toBe('y');
    });
  });

  describe('relationshipTypeToKind / kindToRelationshipType', () => {
    it('covers all known types round-trip', () => {
      const types: import('gitnexus-shared').RelationshipType[] = [
        'EXTENDS',
        'IMPLEMENTS',
        'IMPORTS',
        'CALLS',
        'ACCESSES',
        'INHERITS',
        'USES',
        'CONTAINS',
        'DEFINES',
        'METHOD_OVERRIDES',
        'METHOD_IMPLEMENTS',
        'DECORATES',
        'HAS_METHOD',
        'HAS_PROPERTY',
        'MEMBER_OF',
        'STEP_IN_PROCESS',
        'HANDLES_ROUTE',
        'FETCHES',
        'HANDLES_TOOL',
        'ENTRY_POINT_OF',
        'WRAPS',
        'QUERIES',
      ];
      for (const t of types) {
        const k = relationshipTypeToKind(t);
        expect(kindToRelationshipType(k)).toBe(t);
      }
    });

    it('falls back to CALLS for unknown type', () => {
      expect(relationshipTypeToKind('UNKNOWN' as any)).toBe(CompactEdgeKind.CALLS);
      expect(kindToRelationshipType(99 as any)).toBe('CALLS');
    });
  });

  describe('CompactEdgeStoreBuilder', () => {
    it('adds edges from strings and finalizes', () => {
      const builder = new CompactEdgeStoreBuilder();
      builder.addEdgeFromStrings('n1', 'n2', CompactEdgeKind.CALLS, {
        line: 1,
        column: 2,
        confidence: 0.9,
      });
      builder.addEdgeFromStrings('n2', 'n3', CompactEdgeKind.IMPORTS);

      expect(builder.edgeCount).toBe(2);

      const store = builder.finalize();
      expect(store.edgeCount).toBe(2);
      expect(store.sourceIds).toBeInstanceOf(Uint32Array);
      expect(store.targetIds).toBeInstanceOf(Uint32Array);
      expect(store.edgeKinds).toBeInstanceOf(Uint8Array);
      expect(store.nodePool.resolve(store.sourceIds[0]!)).toBe('n1');
      expect(store.nodePool.resolve(store.targetIds[0]!)).toBe('n2');
      expect(store.edgeKinds[0]).toBe(CompactEdgeKind.CALLS);
      expect(store.metadata[0]).toEqual({ line: 1, column: 2, confidence: 0.9 });
    });

    it('is empty after finalize', () => {
      const builder = new CompactEdgeStoreBuilder();
      builder.addEdgeFromStrings('a', 'b', CompactEdgeKind.EXTENDS);
      builder.finalize();
      expect(builder.edgeCount).toBe(0);
    });
  });

  describe('CsrEdgeView', () => {
    it('returns correct neighbors', () => {
      const builder = new CompactEdgeStoreBuilder();
      builder.addEdgeFromStrings('s1', 't1', CompactEdgeKind.CALLS);
      builder.addEdgeFromStrings('s1', 't2', CompactEdgeKind.IMPORTS);
      builder.addEdgeFromStrings('s2', 't3', CompactEdgeKind.EXTENDS);

      const store = builder.finalize();
      const csr = new CsrEdgeView(store);

      const n1 = csr.neighborsOf(store.nodePool.intern('s1'));
      expect(n1).toHaveLength(2);
      expect(n1.map((n) => store.nodePool.resolve(n.target)).sort()).toEqual(['t1', 't2']);

      const n2 = csr.neighborsOf(store.nodePool.intern('s2'));
      expect(n2).toHaveLength(1);
      expect(store.nodePool.resolve(n2[0]!.target)).toBe('t3');

      expect(csr.neighborsOf(store.nodePool.intern('t1'))).toHaveLength(0);
    });

    it('handles empty store', () => {
      const builder = new CompactEdgeStoreBuilder();
      const store = builder.finalize();
      const csr = new CsrEdgeView(store);
      expect(csr.edgeCount).toBe(0);
      expect(csr.nodeCount).toBe(0);
    });
  });
});
