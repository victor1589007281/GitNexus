/**
 * MRO (Method Resolution Order) pre-computation cache.
 *
 * Converts linear MRO arrays into `Set<DefId>` so `isAncestor()` drops
 * from O(N) array scan to O(1) `Set.has()`.  This is a hot path inside
 * `lookupCore()` — every reference-site lookup can trigger dozens of MRO
 * checks.
 *
 * Construction is a one-time O(N) pass after `buildMro()` completes.
 * Lookup is O(1) per check.
 */

import type { DefId } from 'gitnexus-shared';

export class MroCache {
  /** defId -> Set of ancestor DefIds (includes the def itself). */
  private readonly ancestorSets = new Map<DefId, ReadonlySet<DefId>>();
  /** defId -> frozen MRO array for ordered access. */
  private readonly mroArrays = new Map<DefId, readonly DefId[]>();

  constructor(mroByDefId: ReadonlyMap<DefId, readonly DefId[]>) {
    for (const [defId, ancestors] of mroByDefId) {
      this.mroArrays.set(defId, ancestors);
      // Include the def itself so `isAncestor(def, def)` is true.
      const set = new Set<DefId>(ancestors);
      set.add(defId);
      this.ancestorSets.set(defId, set);
    }
  }

  /** O(1) check: is `candidate` in the MRO of `defId` (or equal to it)? */
  isAncestor(defId: DefId, candidate: DefId): boolean {
    return this.ancestorSets.get(defId)?.has(candidate) ?? false;
  }

  /** O(1) retrieval of the pre-frozen MRO array. */
  getMro(defId: DefId): readonly DefId[] | undefined {
    return this.mroArrays.get(defId);
  }

  /** Number of cached MRO entries. */
  get size(): number {
    return this.ancestorSets.size;
  }
}
