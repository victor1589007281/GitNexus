/**
 * CompactSymbolIndex — two-stage hash compression for cross-file symbol lookup.
 *
 * Stage 1 (build):  mutable `Map<number, number[]>` keyed by symbol hash.
 * Stage 2 (freeze): sorted symbol IDs + offset array + flat location data.
 *
 * Memory: ~4 GB (nested Map + arrays) → ~800 MB (continuous Typed Arrays).
 *
 * @module
 */

// ─── Helpers ────────────────────────────────────────────────────────────────

function binarySearch(arr: Uint32Array, target: number): number {
  let lo = 0;
  let hi = arr.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    const v = arr[mid]!;
    if (v === target) return mid;
    if (v < target) lo = mid + 1;
    else hi = mid - 1;
  }
  return -1;
}

function djb2Hash(str: string): number {
  let hash = 5381;
  for (let i = 0; i < str.length; i++) {
    hash = ((hash << 5) + hash + str.charCodeAt(i)) >>> 0;
  }
  return hash;
}

// ─── Builder (mutable stage) ────────────────────────────────────────────────

/** Location packed into a single 32-bit integer for density. */
export type PackedLocation = number;

export function packLocation(fileId: number, localId: number): PackedLocation {
  // fileId in high 16 bits, localId in low 16 bits.  Caller must ensure
  // both fit in uint16; this is safe for batches ≤ 65K files / symbols.
  return ((fileId & 0xffff) << 16) | (localId & 0xffff);
}

export function unpackLocation(loc: PackedLocation): { fileId: number; localId: number } {
  return {
    fileId: (loc >>> 16) & 0xffff,
    localId: loc & 0xffff,
  };
}

export interface CompactSymbolIndexSnapshot {
  readonly symbolIds: Uint32Array;
  readonly offsetArray: Uint32Array;
  readonly locationData: Uint32Array;
}

export class CompactSymbolIndex {
  private symbolIds: Uint32Array;
  private offsetArray: Uint32Array;
  private locationData: Uint32Array;

  constructor(snapshot: CompactSymbolIndexSnapshot) {
    this.symbolIds = snapshot.symbolIds;
    this.offsetArray = snapshot.offsetArray;
    this.locationData = snapshot.locationData;
  }

  /** O(log N) lookup returning a zero-copy subarray view. */
  lookup(symbolHash: number): Uint32Array | undefined {
    const idx = binarySearch(this.symbolIds, symbolHash);
    if (idx < 0) return undefined;
    const start = this.offsetArray[idx]!;
    const end = this.offsetArray[idx + 1]!;
    return this.locationData.subarray(start, end);
  }

  /** Number of unique symbols in the index. */
  get size(): number {
    return this.symbolIds.length;
  }

  /** Export snapshot for worker transfer (Transferable ArrayBuffers). */
  exportSnapshot(): CompactSymbolIndexSnapshot {
    return {
      symbolIds: this.symbolIds,
      offsetArray: this.offsetArray,
      locationData: this.locationData,
    };
  }

  static importSnapshot(snapshot: CompactSymbolIndexSnapshot): CompactSymbolIndex {
    return new CompactSymbolIndex(snapshot);
  }

  // ─── Factory from mutable build map ───────────────────────────────────────

  static fromBatchMap(
    batchMap: ReadonlyMap<number, readonly PackedLocation[]>,
  ): CompactSymbolIndex {
    const entries = Array.from(batchMap.entries());
    // Sort by symbol hash for binary search.
    entries.sort((a, b) => a[0] - b[0]);

    const symbolCount = entries.length;
    const totalLocs = entries.reduce((sum, e) => sum + e[1].length, 0);

    const symbolIds = new Uint32Array(symbolCount);
    const offsetArray = new Uint32Array(symbolCount + 1);
    const locationData = new Uint32Array(totalLocs);

    let locOffset = 0;
    for (let i = 0; i < symbolCount; i++) {
      const [symHash, locs] = entries[i]!;
      symbolIds[i] = symHash;
      offsetArray[i] = locOffset;
      for (let j = 0; j < locs.length; j++) {
        locationData[locOffset + j] = locs[j]!;
      }
      locOffset += locs.length;
    }
    offsetArray[symbolCount] = locOffset;

    return new CompactSymbolIndex({ symbolIds, offsetArray, locationData });
  }

  /** Hash a symbol name to the uint32 key used by this index. */
  static hashSymbol(name: string): number {
    return djb2Hash(name);
  }
}

// ─── Mutable builder helper ─────────────────────────────────────────────────

export class CompactSymbolIndexBuilder {
  private readonly map = new Map<number, PackedLocation[]>();

  add(symbolName: string, fileId: number, localId: number): void {
    const hash = CompactSymbolIndex.hashSymbol(symbolName);
    let arr = this.map.get(hash);
    if (arr === undefined) {
      arr = [];
      this.map.set(hash, arr);
    }
    arr.push(packLocation(fileId, localId));
  }

  get size(): number {
    return this.map.size;
  }

  freeze(): CompactSymbolIndex {
    return CompactSymbolIndex.fromBatchMap(this.map);
  }
}
