/**
 * `resolveReferenceSites` — drain `ReferenceSite[]` from a finalized
 * `ScopeResolutionIndexes` into a `ReferenceIndex` by routing each site
 * through the appropriate scope-aware `Registry.lookup` (RFC §3.2 Phase 4).
 *
 * This is the missing producer that `emit-references.ts` (#925) was
 * waiting on. The two together form the registry-primary resolution
 * pipeline:
 *
 *     ScopeResolutionIndexes.referenceSites
 *        │  resolveReferenceSites
 *        ▼
 *     ReferenceIndex
 *        │  emitReferencesToGraph
 *        ▼
 *     graph: CALLS / ACCESSES / INHERITS / USES edges
 *
 * ## What this module does
 *
 *   - For each `ReferenceSite`, picks the registry by `kind`:
 *     · `call` / `inherits`        → MethodRegistry / ClassRegistry (call-form aware)
 *     · `read` / `write`           → FieldRegistry  (falls through to MethodRegistry for free names)
 *     · `type-reference`           → ClassRegistry
 *     · `import-use`               → all three (best-effort name-lookup)
 *   - Calls `Registry.lookup` with the site's `inScope`, optional
 *     explicit receiver, and arity.
 *   - Takes the top-ranked `Resolution` (best by confidence + tie-break
 *     cascade); folds it into a `Reference` record and bins by source scope.
 *
 * ## What this module does NOT do
 *
 *   - No AST walks. The `ReferenceSite[]` is already extracted.
 *   - No language switches. Per-language behavior flows through
 *     `RegistryProviders.arityCompatibility` (see `RegistryContext`).
 *   - No multi-candidate fan-out. We pick `[0]` per RFC §4.3 ("one-shot
 *     answer"). The full ranked list is preserved in the per-site
 *     resolution but not emitted as multiple edges; callers that want
 *     branch-on-ambiguity behavior should consume the registries directly.
 */

import { Worker } from 'node:worker_threads';
import os from 'node:os';
import {
  buildClassRegistry,
  buildFieldRegistry,
  buildMethodRegistry,
  CLASS_KINDS,
  FIELD_KINDS,
  METHOD_KINDS,
  type ClassRegistry,
  type DefId,
  type FieldRegistry,
  type MethodRegistry,
  type Reference,
  type ReferenceIndex,
  type ReferenceSite,
  type RegistryContext,
  type RegistryProviders,
  type Resolution,
  type ScopeId,
} from 'gitnexus-shared';
import type { ScopeResolutionIndexes } from './model/scope-resolution-indexes.js';
import { yieldControl } from './utils/yield-control.js';
import { LookupResultCache, fnv1a32 } from './scope-resolution/lookup-cache.js';
import {
  serializeScopeResolutionIndexes,
  type MemberSnapshots,
} from './scope-resolution-worker-data.js';

// ─── Public API ─────────────────────────────────────────────────────────────

export interface ResolveReferencesInput {
  readonly scopes: ScopeResolutionIndexes;
  /** Provider hooks consumed by the registries (e.g. `arityCompatibility`). */
  readonly providers?: RegistryProviders;
  /** Required owner-keyed member lookup used by Step 2 receiver/MRO walks. */
  readonly ownedMembersByOwner: RegistryContext['ownedMembersByOwner'];
  /** Optional language identifier for worker parallelization. */
  readonly language?: string;
  /**
   * Registry snapshots used to build the worker-side `memberIndex`.
   * Required when `language` is set and total sites exceed the worker
   * threshold, because `SymbolDefinition` has no `name` field and the
   * serializer cannot derive owner→member mappings from `defs` alone.
   */
  readonly memberSnapshots?: MemberSnapshots;
}

export interface ResolveStats {
  readonly sitesProcessed: number;
  readonly referencesEmitted: number;
  /** Sites where `Registry.lookup` returned no candidates. */
  readonly unresolved: number;
}

export interface ResolveReferencesOutput {
  readonly referenceIndex: ReferenceIndex;
  readonly stats: ResolveStats;
}

const WORKER_THRESHOLD = 100_000;
const MAX_WORKERS = Math.max(1, os.cpus().length - 1);

/**
 * Resolve every `ReferenceSite` in `scopes.referenceSites` against the
 * matching registry and produce a `ReferenceIndex` keyed by source scope
 * + target def.
 */
export async function resolveReferenceSites(
  input: ResolveReferencesInput,
): Promise<ResolveReferencesOutput> {
  const { scopes } = input;
  const totalSites = scopes.referenceSites.length;

  // Use worker threads for large batches when language is known.
  if (
    totalSites >= WORKER_THRESHOLD &&
    input.language !== undefined &&
    MAX_WORKERS > 1 &&
    process.env.GITNEXUS_DISABLE_SCOPE_WORKERS !== '1'
  ) {
    return resolveReferenceSitesParallel(input);
  }

  const providers: RegistryProviders = input.providers ?? {};

  const ctx: RegistryContext = {
    scopes: scopes.scopeTree,
    defs: scopes.defs,
    qualifiedNames: scopes.qualifiedNames,
    moduleScopes: scopes.moduleScopes,
    ownedMembersByOwner: input.ownedMembersByOwner,
    methodDispatch: scopes.methodDispatch,
    providers,
    receiverTypeCache: new Map<string, DefId | undefined>(),
  };

  const classRegistry = buildClassRegistry(ctx);
  const methodRegistry = buildMethodRegistry(ctx);
  const fieldRegistry = buildFieldRegistry(ctx);

  // bySourceScope is the canonical index; byTargetDef is derived from it.
  const bySourceScope = new Map<ScopeId, Reference[]>();
  const byTargetDef = new Map<string, Reference[]>();

  let sitesProcessed = 0;
  let referencesEmitted = 0;
  let unresolved = 0;

  // Lookup result cache with composite hash key and hit-rate telemetry.
  const lookupCache = new LookupResultCache();

  const YIELD_INTERVAL = 50_000;

  for (let i = 0; i < totalSites; i++) {
    const site = scopes.referenceSites[i]!;
    sitesProcessed++;

    const cacheKey = buildLookupCacheKey(site);
    let resolutions = lookupCache.get(cacheKey);
    if (resolutions === undefined) {
      resolutions = lookupForSite(site, classRegistry, methodRegistry, fieldRegistry);
      lookupCache.set(cacheKey, resolutions);
    }

    if (resolutions.length === 0) {
      unresolved++;
      continue;
    }

    const top = resolutions[0]!;
    const ref = buildReference(site, top);
    referencesEmitted++;

    let bySource = bySourceScope.get(site.inScope);
    if (bySource === undefined) {
      bySource = [];
      bySourceScope.set(site.inScope, bySource);
    }
    bySource.push(ref);

    let byTarget = byTargetDef.get(top.def.nodeId);
    if (byTarget === undefined) {
      byTarget = [];
      byTargetDef.set(top.def.nodeId, byTarget);
    }
    byTarget.push(ref);

    // Yield to event loop every YIELD_INTERVAL sites so progress
    // callbacks and signal handlers can fire.
    if (i % YIELD_INTERVAL === 0 && i > 0) {
      await yieldControl();
    }
  }

  const cacheStats = lookupCache.stats;
  if (cacheStats.hits + cacheStats.misses > 0 && process.env.GITNEXUS_VERBOSE) {
    const hitRate = (cacheStats.hitRate * 100).toFixed(1);
    // eslint-disable-next-line no-console
    console.log(
      `[resolveReferenceSites] cache hit rate: ${hitRate}% (${cacheStats.hits}/${cacheStats.hits + cacheStats.misses})`,
    );
  }

  return {
    referenceIndex: { bySourceScope, byTargetDef },
    stats: { sitesProcessed, referencesEmitted, unresolved },
  };
}

async function resolveReferenceSitesParallel(
  input: ResolveReferencesInput,
): Promise<ResolveReferencesOutput> {
  const { scopes } = input;
  const language = input.language!;
  const providers = input.providers ?? {};

  const serialized = serializeScopeResolutionIndexes(
    scopes,
    language,
    providers.arityCompatibility !== undefined,
    providers.constraintCompatibility !== undefined,
    input.memberSnapshots!,
  );

  const workerCount = Math.min(
    MAX_WORKERS,
    Math.ceil(scopes.referenceSites.length / WORKER_THRESHOLD),
  );

  // Greedy balanced partition: sort files by site count descending,
  // then assign each file to the worker with the fewest sites so far.
  const sitesByFile = new Map<string, ReferenceSite[]>();
  for (const site of scopes.referenceSites) {
    const scope = scopes.scopeTree.getScope(site.inScope);
    const filePath = scope?.filePath ?? '__unknown__';
    let arr = sitesByFile.get(filePath);
    if (!arr) {
      arr = [];
      sitesByFile.set(filePath, arr);
    }
    arr.push(site);
  }

  const fileEntries = Array.from(sitesByFile.entries());
  fileEntries.sort((a, b) => b[1].length - a[1].length);

  const batches: ReferenceSite[][] = Array.from({ length: workerCount }, () => []);
  const batchSizes = new Array(workerCount).fill(0);

  for (const [, sites] of fileEntries) {
    let minIdx = 0;
    for (let i = 1; i < workerCount; i++) {
      if (batchSizes[i]! < batchSizes[minIdx]!) minIdx = i;
    }
    batches[minIdx]!.push(...sites);
    batchSizes[minIdx]! += sites.length;
  }

  const workerUrl = new URL('./workers/scope-resolution-worker.js', import.meta.url);

  const workers = batches.map((sites) => {
    return new Promise<
      | {
          bySourceScope: Array<[ScopeId, Reference[]]>;
          byTargetDef: Array<[string, Reference[]]>;
          stats: ResolveStats;
        }
      | { error: string; stack?: string }
    >((resolve, reject) => {
      const worker = new Worker(workerUrl, {
        workerData: { sites, context: serialized },
      });
      worker.on('message', (msg) => {
        resolve(msg);
        worker.terminate().catch(() => {});
      });
      worker.on('error', (err) => {
        reject(err);
        worker.terminate().catch(() => {});
      });
      worker.on('exit', (code) => {
        if (code !== 0) {
          reject(new Error(`scope-resolution-worker exited with code ${code}`));
        }
      });
    });
  });

  const results = await Promise.all(workers);

  const bySourceScope = new Map<ScopeId, Reference[]>();
  const byTargetDef = new Map<string, Reference[]>();
  let sitesProcessed = 0;
  let referencesEmitted = 0;
  let unresolved = 0;

  for (const result of results) {
    if ('error' in result) {
      throw new Error(`scope-resolution-worker failed: ${result.error}\n${result.stack ?? ''}`);
    }
    for (const [scopeId, refs] of result.bySourceScope) {
      const existing = bySourceScope.get(scopeId);
      if (existing) existing.push(...refs);
      else bySourceScope.set(scopeId, refs);
    }
    for (const [defId, refs] of result.byTargetDef) {
      const existing = byTargetDef.get(defId);
      if (existing) existing.push(...refs);
      else byTargetDef.set(defId, refs);
    }
    sitesProcessed += result.stats.sitesProcessed;
    referencesEmitted += result.stats.referencesEmitted;
    unresolved += result.stats.unresolved;
  }

  return {
    referenceIndex: { bySourceScope, byTargetDef },
    stats: { sitesProcessed, referencesEmitted, unresolved },
  };
}

/** Build a composite hash cache key for a ReferenceSite. */
function buildLookupCacheKey(
  site: ReferenceSite,
): import('./scope-resolution/lookup-cache.js').LookupCacheKey {
  // Map ReferenceSite.kind string to a stable numeric enum.
  const kindMap: Record<string, number> = {
    call: 1,
    read: 2,
    write: 3,
    inherits: 4,
    'type-reference': 5,
    'import-use': 6,
  };
  return {
    scopeChainHash: fnv1a32(site.inScope),
    nameId: fnv1a32(site.name),
    kind: kindMap[site.kind] ?? 0,
  };
}

// ─── Internal ───────────────────────────────────────────────────────────────

/**
 * Pick the right registry for the site's `kind` and call `lookup`.
 *
 * The kind→registry mapping mirrors `mapKindToType` in `emit-references.ts`:
 *
 *   | site.kind        | primary registry  | acceptedKinds source         |
 *   |------------------|-------------------|------------------------------|
 *   | `call`           | MethodRegistry    | METHOD_KINDS (Method/Func/Ctor)
 *   | `inherits`       | ClassRegistry     | CLASS_KINDS                  |
 *   | `type-reference` | ClassRegistry     | CLASS_KINDS                  |
 *   | `read`/`write`   | FieldRegistry     | FIELD_KINDS                  |
 *   | `import-use`     | tiered fallback   | METHOD ∪ CLASS ∪ FIELD       |
 *
 * `import-use` doesn't have a single registry — the imported name might
 * be a class, a function, or a constant. Try each in priority order and
 * return the first non-empty result. Provenance still flows through the
 * scope's `bindings` (Step 1 lexical hit), so the lookup is correct
 * regardless of which registry surfaces the def.
 */
function lookupForSite(
  site: ReferenceSite,
  classRegistry: ClassRegistry,
  methodRegistry: MethodRegistry,
  fieldRegistry: FieldRegistry,
): readonly Resolution[] {
  switch (site.kind) {
    case 'call': {
      // Avoid allocating an options object for the common case where
      // neither arity nor explicitReceiver is present.
      if (site.arity === undefined && site.explicitReceiver === undefined) {
        return methodRegistry.lookup(site.name, site.inScope);
      }
      const opts: Parameters<MethodRegistry['lookup']>[2] = {
        ...(site.arity !== undefined ? { callsite: { arity: site.arity } } : {}),
        ...(site.explicitReceiver !== undefined ? { explicitReceiver: site.explicitReceiver } : {}),
      };
      return methodRegistry.lookup(site.name, site.inScope, opts);
    }
    case 'inherits':
    case 'type-reference': {
      return classRegistry.lookup(site.name, site.inScope);
    }
    case 'read':
    case 'write': {
      // Try field first; fall through to method then class so bare-name
      // reads of a function (e.g. `cb = save`) still resolve.
      if (site.explicitReceiver !== undefined) {
        const fieldHits = fieldRegistry.lookup(site.name, site.inScope, {
          explicitReceiver: site.explicitReceiver,
        });
        if (fieldHits.length > 0) return fieldHits;
      } else {
        const fieldHits = fieldRegistry.lookup(site.name, site.inScope);
        if (fieldHits.length > 0) return fieldHits;
      }
      const methodHits = methodRegistry.lookup(site.name, site.inScope);
      if (methodHits.length > 0) return methodHits;
      return classRegistry.lookup(site.name, site.inScope);
    }
    case 'import-use': {
      // Try class, method, then field. The lexical-hit Step 1 in
      // `lookupCore` handles the actual binding lookup; the choice of
      // registry only narrows `acceptedKinds`.
      const classHits = classRegistry.lookup(site.name, site.inScope);
      if (classHits.length > 0) return classHits;
      const methodHits = methodRegistry.lookup(site.name, site.inScope);
      if (methodHits.length > 0) return methodHits;
      return fieldRegistry.lookup(site.name, site.inScope);
    }
  }
}

/** Compose a `Reference` record from a site + its top resolution. */
function buildReference(site: ReferenceSite, top: Resolution): Reference {
  return {
    fromScope: site.inScope,
    toDef: top.def.nodeId,
    atRange: site.atRange,
    kind: site.kind,
    confidence: top.confidence,
    evidence: top.evidence,
  };
}

// Re-export the kind sets so consumers don't have to import them
// separately when constructing custom resolution flows. The mappings
// stay in `gitnexus-shared` (single source of truth); this is a
// convenience pass-through only.
export { CLASS_KINDS, METHOD_KINDS, FIELD_KINDS };
