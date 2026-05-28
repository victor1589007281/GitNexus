/**
 * Lookup result cache with composite hash key and hit-rate telemetry.
 *
 * Many reference sites share identical `(scopeChain, name, kind)` context,
 * especially in C++ headers included by many translation units.  Caching
 * lookup results avoids redundant registry traversals.
 *
 * The composite key is a 96-bit BigInt built from three 32-bit FNV-1a
 * hashes: `scopeChainHash`, `nameId`, and `kind`.  Collisions are
 * astronomically unlikely for realistic workloads.
 */

import type { Resolution } from 'gitnexus-shared';

export interface LookupCacheKey {
  /** FNV-1a hash of the scope chain. */
  scopeChainHash: number;
  /** Symbol name string-pool ID or raw hash. */
  nameId: number;
  /** Reference kind enum value. */
  kind: number;
}

export class LookupResultCache {
  private cache = new Map<bigint, readonly Resolution[]>();
  private hits = 0;
  private misses = 0;

  get(key: LookupCacheKey): readonly Resolution[] | undefined {
    const composite = combineHash(key.scopeChainHash, key.nameId, key.kind);
    const result = this.cache.get(composite);
    if (result !== undefined) this.hits++;
    else this.misses++;
    return result;
  }

  set(key: LookupCacheKey, result: readonly Resolution[]): void {
    const composite = combineHash(key.scopeChainHash, key.nameId, key.kind);
    this.cache.set(composite, result);
  }

  get hitRate(): number {
    const total = this.hits + this.misses;
    return total > 0 ? this.hits / total : 0;
  }

  get stats(): { hits: number; misses: number; hitRate: number } {
    return { hits: this.hits, misses: this.misses, hitRate: this.hitRate };
  }
}

/** Pack three 32-bit integers into one 96-bit BigInt key. */
function combineHash(h1: number, h2: number, h3: number): bigint {
  // Mask to 32-bit unsigned before shifting to avoid sign-extension issues.
  const u1 = BigInt(h1 >>> 0);
  const u2 = BigInt(h2 >>> 0);
  const u3 = BigInt(h3 >>> 0);
  return (u1 << 64n) | (u2 << 32n) | u3;
}

/**
 * FNV-1a 32-bit hash — fast, decent avalanche, no deps.
 *
 * @param input  UTF-8 string to hash.
 * @returns  32-bit unsigned hash.
 */
export function fnv1a32(input: string): number {
  let hash = 0x811c9dc5;
  for (let i = 0; i < input.length; i++) {
    hash ^= input.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return hash >>> 0;
}
