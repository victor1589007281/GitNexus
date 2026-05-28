/**
 * CompactEdgeStore — Typed Arrays + CSR format for memory-efficient
 * edge storage during ingestion phases.
 *
 * Replaces per-edge JS objects (~200 bytes) with packed typed arrays
 * (~16–40 bytes per edge).  For repos that generate 100M+ edges this
 * cuts edge-storage memory from >20 GB to <4 GB.
 *
 * Design: `docs/plans/2026-04-20-001-refactor-emit-pipeline-generalization-plan.md`
 */

import type { RelationshipType } from 'gitnexus-shared';

// ─── Edge kind enum (1 byte per edge) ───────────────────────────────────────

export const enum CompactEdgeKind {
  EXTENDS = 1,
  IMPLEMENTS = 2,
  IMPORTS = 3,
  CALLS = 4,
  ACCESSES = 5,
  INHERITS = 6,
  USES = 7,
  CONTAINS = 8,
  DEFINES = 9,
  REFERENCES = 10,
  METHOD_OVERRIDES = 11,
  METHOD_IMPLEMENTS = 12,
  DECORATES = 13,
  HAS_METHOD = 14,
  HAS_PROPERTY = 15,
  MEMBER_OF = 16,
  STEP_IN_PROCESS = 17,
  HANDLES_ROUTE = 18,
  FETCHES = 19,
  HANDLES_TOOL = 20,
  ENTRY_POINT_OF = 21,
  WRAPS = 22,
  QUERIES = 23,
}

const REL_TYPE_TO_KIND: Record<string, CompactEdgeKind> = {
  EXTENDS: CompactEdgeKind.EXTENDS,
  IMPLEMENTS: CompactEdgeKind.IMPLEMENTS,
  IMPORTS: CompactEdgeKind.IMPORTS,
  CALLS: CompactEdgeKind.CALLS,
  ACCESSES: CompactEdgeKind.ACCESSES,
  INHERITS: CompactEdgeKind.INHERITS,
  USES: CompactEdgeKind.USES,
  CONTAINS: CompactEdgeKind.CONTAINS,
  DEFINES: CompactEdgeKind.DEFINES,
  METHOD_OVERRIDES: CompactEdgeKind.METHOD_OVERRIDES,
  METHOD_IMPLEMENTS: CompactEdgeKind.METHOD_IMPLEMENTS,
  DECORATES: CompactEdgeKind.DECORATES,
  HAS_METHOD: CompactEdgeKind.HAS_METHOD,
  HAS_PROPERTY: CompactEdgeKind.HAS_PROPERTY,
  MEMBER_OF: CompactEdgeKind.MEMBER_OF,
  STEP_IN_PROCESS: CompactEdgeKind.STEP_IN_PROCESS,
  HANDLES_ROUTE: CompactEdgeKind.HANDLES_ROUTE,
  FETCHES: CompactEdgeKind.FETCHES,
  HANDLES_TOOL: CompactEdgeKind.HANDLES_TOOL,
  ENTRY_POINT_OF: CompactEdgeKind.ENTRY_POINT_OF,
  WRAPS: CompactEdgeKind.WRAPS,
  QUERIES: CompactEdgeKind.QUERIES,
};

export function relationshipTypeToKind(t: RelationshipType): CompactEdgeKind {
  return REL_TYPE_TO_KIND[t] ?? CompactEdgeKind.CALLS;
}

export function kindToRelationshipType(k: CompactEdgeKind): RelationshipType {
  switch (k) {
    case CompactEdgeKind.EXTENDS:
      return 'EXTENDS';
    case CompactEdgeKind.IMPLEMENTS:
      return 'IMPLEMENTS';
    case CompactEdgeKind.IMPORTS:
      return 'IMPORTS';
    case CompactEdgeKind.CALLS:
      return 'CALLS';
    case CompactEdgeKind.ACCESSES:
      return 'ACCESSES';
    case CompactEdgeKind.INHERITS:
      return 'INHERITS';
    case CompactEdgeKind.USES:
      return 'USES';
    case CompactEdgeKind.CONTAINS:
      return 'CONTAINS';
    case CompactEdgeKind.DEFINES:
      return 'DEFINES';
    case CompactEdgeKind.METHOD_OVERRIDES:
      return 'METHOD_OVERRIDES';
    case CompactEdgeKind.METHOD_IMPLEMENTS:
      return 'METHOD_IMPLEMENTS';
    case CompactEdgeKind.DECORATES:
      return 'DECORATES';
    case CompactEdgeKind.HAS_METHOD:
      return 'HAS_METHOD';
    case CompactEdgeKind.HAS_PROPERTY:
      return 'HAS_PROPERTY';
    case CompactEdgeKind.MEMBER_OF:
      return 'MEMBER_OF';
    case CompactEdgeKind.STEP_IN_PROCESS:
      return 'STEP_IN_PROCESS';
    case CompactEdgeKind.HANDLES_ROUTE:
      return 'HANDLES_ROUTE';
    case CompactEdgeKind.FETCHES:
      return 'FETCHES';
    case CompactEdgeKind.HANDLES_TOOL:
      return 'HANDLES_TOOL';
    case CompactEdgeKind.ENTRY_POINT_OF:
      return 'ENTRY_POINT_OF';
    case CompactEdgeKind.WRAPS:
      return 'WRAPS';
    case CompactEdgeKind.QUERIES:
      return 'QUERIES';
    default:
      return 'CALLS';
  }
}

// ─── StringPool ─────────────────────────────────────────────────────────────

/** Deduplicated string → integer ID mapping. */
export class StringPool {
  private readonly idToStr: string[] = [];
  private readonly strToId = new Map<string, number>();

  intern(s: string): number {
    let id = this.strToId.get(s);
    if (id === undefined) {
      id = this.idToStr.length;
      this.strToId.set(s, id);
      this.idToStr.push(s);
    }
    return id;
  }

  resolve(id: number): string | undefined {
    return this.idToStr[id];
  }

  get size(): number {
    return this.idToStr.length;
  }

  /** Export for worker transfer / external serialization. */
  toArray(): readonly string[] {
    return this.idToStr;
  }

  static fromArray(arr: readonly string[]): StringPool {
    const pool = new StringPool();
    for (let i = 0; i < arr.length; i++) {
      pool.strToId.set(arr[i]!, i);
    }
    // Direct assignment avoids re-interning overhead.
    (pool.idToStr as string[]).push(...arr);
    return pool;
  }
}

// ─── Compact edge record ────────────────────────────────────────────────────

export interface CompactEdge {
  readonly sourceId: number;
  readonly targetId: number;
  readonly kind: CompactEdgeKind;
  /** Optional per-edge metadata (line, column, confidence). */
  readonly meta?: CompactEdgeMeta;
}

export interface CompactEdgeMeta {
  readonly line: number;
  readonly column: number;
  readonly confidence: number; // 0..1 stored as uint8 / 255
}

// ─── CompactEdgeStore (immutable, frozen after build) ───────────────────────

export interface CompactEdgeStore {
  readonly nodePool: StringPool;
  readonly sourceIds: Uint32Array;
  readonly targetIds: Uint32Array;
  readonly edgeKinds: Uint8Array;
  /** Optional: if metadata is present, length == edge count; otherwise empty. */
  readonly metadata: ReadonlyArray<CompactEdgeMeta | undefined>;
  readonly edgeCount: number;
}

/** Builder that accumulates edges in growable buffers then freezes. */
export class CompactEdgeStoreBuilder {
  private readonly nodePool = new StringPool();
  private sourceIds: number[] = [];
  private targetIds: number[] = [];
  private edgeKinds: number[] = [];
  private metadata: (CompactEdgeMeta | undefined)[] = [];

  private ensureNodeId(nodeId: string): number {
    return this.nodePool.intern(nodeId);
  }

  addEdge(edge: CompactEdge): void {
    this.sourceIds.push(edge.sourceId);
    this.targetIds.push(edge.targetId);
    this.edgeKinds.push(edge.kind);
    this.metadata.push(edge.meta);
  }

  addEdgeFromStrings(
    sourceNodeId: string,
    targetNodeId: string,
    kind: CompactEdgeKind,
    meta?: CompactEdgeMeta,
  ): void {
    this.sourceIds.push(this.ensureNodeId(sourceNodeId));
    this.targetIds.push(this.ensureNodeId(targetNodeId));
    this.edgeKinds.push(kind);
    this.metadata.push(meta);
  }

  get edgeCount(): number {
    return this.sourceIds.length;
  }

  finalize(): CompactEdgeStore {
    const count = this.sourceIds.length;
    const s = new Uint32Array(this.sourceIds);
    const t = new Uint32Array(this.targetIds);
    const k = new Uint8Array(this.edgeKinds);
    // Freeze metadata array so consumers can't mutate the builder's internal
    // state after finalize.
    const meta = Object.freeze([...this.metadata]);

    // Release the growable JS arrays so GC can reclaim them.
    this.sourceIds = [];
    this.targetIds = [];
    this.edgeKinds = [];
    this.metadata = [];

    return {
      nodePool: this.nodePool,
      sourceIds: s,
      targetIds: t,
      edgeKinds: k,
      metadata: meta,
      edgeCount: count,
    };
  }
}

// ─── CSR (Compressed Sparse Row) view ───────────────────────────────────────

/**
 * CSR view over a CompactEdgeStore for fast "edges from source X" lookups.
 * Built once in O(N) time; lookups are O(1) row start + O(degree) scan.
 */
export class CsrEdgeView {
  private readonly rowPtr: Uint32Array;
  private readonly colIdx: Uint32Array;
  private readonly kinds: Uint8Array;
  private readonly meta: ReadonlyArray<CompactEdgeMeta | undefined>;
  private readonly _nodeCount: number;

  constructor(store: CompactEdgeStore) {
    const n = store.nodePool.size;
    this._nodeCount = n;
    const m = store.edgeCount;

    // 1. Count out-degrees.
    const degree = new Uint32Array(n);
    for (let i = 0; i < m; i++) {
      degree[store.sourceIds[i]!]++;
    }

    // 2. Prefix sum → rowPtr.
    this.rowPtr = new Uint32Array(n + 1);
    let sum = 0;
    for (let i = 0; i < n; i++) {
      this.rowPtr[i] = sum;
      sum += degree[i]!;
    }
    this.rowPtr[n] = sum;

    // 3. Reset degree copy to track write positions.
    const next = new Uint32Array(n);
    for (let i = 0; i < n; i++) {
      next[i] = this.rowPtr[i]!;
    }

    // 4. Scatter edges.
    this.colIdx = new Uint32Array(m);
    this.kinds = new Uint8Array(m);
    for (let i = 0; i < m; i++) {
      const src = store.sourceIds[i]!;
      const pos = next[src]!;
      this.colIdx[pos] = store.targetIds[i]!;
      this.kinds[pos] = store.edgeKinds[i]!;
      next[src] = pos + 1;
    }

    this.meta = store.metadata;
  }

  /** Return targets + kinds for all edges sourced from `nodeId`. */
  neighborsOf(nodeId: number): { target: number; kind: CompactEdgeKind; meta?: CompactEdgeMeta }[] {
    if (nodeId < 0 || nodeId >= this._nodeCount) return [];
    const start = this.rowPtr[nodeId]!;
    const end = this.rowPtr[nodeId + 1]!;
    const out: { target: number; kind: CompactEdgeKind; meta?: CompactEdgeMeta }[] = [];
    for (let i = start; i < end; i++) {
      out.push({
        target: this.colIdx[i]!,
        kind: this.kinds[i]! as CompactEdgeKind,
        meta: this.meta[i],
      });
    }
    return out;
  }

  get nodeCount(): number {
    return this._nodeCount;
  }

  get edgeCount(): number {
    return this.colIdx.length;
  }
}
