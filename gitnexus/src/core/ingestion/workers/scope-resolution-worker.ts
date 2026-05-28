/**
 * `scope-resolution-worker.ts` — Worker thread for parallel reference resolution.
 *
 * Receives a serialized read-only snapshot of `ScopeResolutionIndexes` +
 * a flat member index + a batch of `ReferenceSite`s via `workerData`.
 * Rebuilds a local `RegistryContext`, runs the resolution loop on the
 * batch, and posts the resulting `ReferenceIndex` + stats back.
 */

import { parentPort, workerData } from 'node:worker_threads';
import {
  buildClassRegistry,
  buildFieldRegistry,
  buildMethodRegistry,
  buildDefIndex,
  buildScopeTree,
  type ClassRegistry,
  type DefId,
  type FieldRegistry,
  type MethodRegistry,
  type Reference,
  type ReferenceSite,
  type RegistryContext,
  type RegistryProviders,
  type Resolution,
  type ScopeId,
  type ScopeTree,
  type DefIndex,
  type MethodDispatchIndex,
  type SymbolDefinition,
  type Scope,
  type BindingRef,
  type QualifiedNameIndex,
  type ModuleScopeIndex,
} from 'gitnexus-shared';
import type { SerializedRegistryContext } from '../scope-resolution-worker-data.js';

// ─── Rebuild indexes ──────────────────────────────────────────────────────────

function rebuildScopeTree(scopes: SerializedRegistryContext['scopes'], defs: DefIndex): ScopeTree {
  const scopeArray: Scope[] = scopes.map(([, s]) => {
    const bindings = new Map<string, BindingRef[]>();
    for (const [name, refs] of s.bindings) {
      bindings.set(
        name,
        refs.map((r) => {
          const def = defs.get(r.defId);
          if (!def) {
            throw new Error(
              `scope-resolution-worker: missing def ${r.defId} for binding ${name} in scope ${s.id}`,
            );
          }
          const ref: BindingRef = {
            def,
            origin: r.origin,
          };
          if (r.via !== undefined) {
            (ref as any).via = r.via;
          }
          return ref;
        }),
      );
    }
    const typeBindings = new Map<
      string,
      Scope['typeBindings'] extends ReadonlyMap<string, infer V> ? V : never
    >();
    for (const [name, ref] of s.typeBindings) {
      typeBindings.set(name, ref);
    }
    return {
      id: s.id,
      parent: s.parent,
      kind: s.kind,
      range: s.range,
      filePath: s.filePath,
      bindings,
      ownedDefs: s.ownedDefs
        .map((id) => defs.get(id))
        .filter((d): d is SymbolDefinition => d !== undefined),
      imports: s.imports as Scope['imports'],
      typeBindings,
    };
  });
  return buildScopeTree(scopeArray);
}

function rebuildMethodDispatch(
  input: SerializedRegistryContext['methodDispatch'],
): MethodDispatchIndex {
  const mroByOwnerDefId = new Map(input.mroByOwnerDefId);
  const implsByInterfaceDefId = new Map(input.implsByInterfaceDefId);
  const mroWithSelfByOwnerDefId = new Map(input.mroWithSelfByOwnerDefId);
  const extendsOnlyMroByOwnerDefId = input.extendsOnlyMroByOwnerDefId
    ? new Map(input.extendsOnlyMroByOwnerDefId)
    : undefined;

  const EMPTY: readonly DefId[] = Object.freeze([]);

  const base: MethodDispatchIndex = {
    mroByOwnerDefId,
    implsByInterfaceDefId,
    mroWithSelfByOwnerDefId,
    mroFor(ownerDefId: DefId): readonly DefId[] {
      return mroByOwnerDefId.get(ownerDefId) ?? EMPTY;
    },
    implementorsOf(interfaceDefId: DefId): readonly DefId[] {
      return implsByInterfaceDefId.get(interfaceDefId) ?? EMPTY;
    },
    mroWithSelf(ownerDefId: DefId): readonly DefId[] {
      return mroWithSelfByOwnerDefId.get(ownerDefId) ?? EMPTY;
    },
  };

  if (extendsOnlyMroByOwnerDefId !== undefined) {
    return {
      ...base,
      extendsOnlyMroByOwnerDefId,
      extendsOnlyMroFor(ownerDefId: DefId): readonly DefId[] {
        return extendsOnlyMroByOwnerDefId.get(ownerDefId) ?? EMPTY;
      },
    };
  }
  return base;
}

function wrapQualifiedNames(map: Map<string, readonly DefId[]>): QualifiedNameIndex {
  const EMPTY: readonly DefId[] = Object.freeze([]);
  return {
    byQualifiedName: map,
    get size() {
      return map.size;
    },
    get(qualifiedName: string): readonly DefId[] {
      return map.get(qualifiedName) ?? EMPTY;
    },
    has(qualifiedName: string): boolean {
      return map.has(qualifiedName);
    },
  };
}

function wrapModuleScopes(map: Map<string, ScopeId>): ModuleScopeIndex {
  return {
    byFilePath: map,
    get size() {
      return map.size;
    },
    get(filePath: string): ScopeId | undefined {
      return map.get(filePath);
    },
    has(filePath: string): boolean {
      return map.has(filePath);
    },
  };
}

// ─── Load language providers ──────────────────────────────────────────────────

async function loadProviders(
  language: string,
  hasArity: boolean,
  hasConstraint: boolean,
): Promise<RegistryProviders> {
  const providers: RegistryProviders = {};
  if (!hasArity) return providers;

  if (language === 'cpp') {
    const { cppArityCompatibility } = await import('../languages/cpp/arity.js');
    providers.arityCompatibility = (callsite, def) => cppArityCompatibility(def, callsite);
  }
  // Extend here for other languages that supply arity compatibility.

  if (hasConstraint && language === 'cpp') {
    const { cppConstraintCompatibility } = await import('../languages/cpp/constraint-filter.js');
    providers.constraintCompatibility = (callsite, def, ctx) =>
      cppConstraintCompatibility(callsite, def, ctx);
  }

  return providers;
}

// ─── Lookup dispatch (mirrors resolve-references.ts lookupForSite) ────────────

function lookupForSite(
  site: ReferenceSite,
  classRegistry: ClassRegistry,
  methodRegistry: MethodRegistry,
  fieldRegistry: FieldRegistry,
): readonly Resolution[] {
  switch (site.kind) {
    case 'call': {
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
      const classHits = classRegistry.lookup(site.name, site.inScope);
      if (classHits.length > 0) return classHits;
      const methodHits = methodRegistry.lookup(site.name, site.inScope);
      if (methodHits.length > 0) return methodHits;
      return fieldRegistry.lookup(site.name, site.inScope);
    }
  }
}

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

function buildCacheKey(site: ReferenceSite): string {
  const arity = site.arity ?? '';
  const receiver = site.explicitReceiver?.name ?? '';
  return `${site.name}\x00${site.inScope}\x00${site.kind}\x00${arity}\x00${receiver}`;
}

// ─── Main worker logic ────────────────────────────────────────────────────────

async function run() {
  const input = workerData as {
    sites: ReferenceSite[];
    context: SerializedRegistryContext;
  };

  const defs = buildDefIndex(input.context.defs.map(([, d]) => d));
  const scopeTree = rebuildScopeTree(input.context.scopes, defs);
  const qualifiedNames = wrapQualifiedNames(new Map(input.context.qualifiedNames));
  const moduleScopes = wrapModuleScopes(new Map(input.context.moduleScopes));
  const methodDispatch = rebuildMethodDispatch(input.context.methodDispatch);
  const memberMap = new Map(input.context.memberIndex);
  const EMPTY: readonly SymbolDefinition[] = Object.freeze([]);

  const ownedMembersByOwner = (
    ownerDefId: DefId,
    memberName: string,
  ): readonly SymbolDefinition[] => {
    const defIds = memberMap.get(`${ownerDefId}\x00${memberName}`);
    if (!defIds || defIds.length === 0) return EMPTY;
    const result: SymbolDefinition[] = [];
    for (const id of defIds) {
      const def = defs.get(id);
      if (def) result.push(def);
    }
    return result;
  };

  const providers = await loadProviders(
    input.context.language,
    input.context.hasArityCompatibility,
    input.context.hasConstraintCompatibility,
  );

  const ctx: RegistryContext = {
    scopes: scopeTree,
    defs,
    qualifiedNames,
    moduleScopes,
    ownedMembersByOwner,
    methodDispatch,
    providers,
    receiverTypeCache: new Map<string, DefId | undefined>(),
  };

  const classRegistry = buildClassRegistry(ctx);
  const methodRegistry = buildMethodRegistry(ctx);
  const fieldRegistry = buildFieldRegistry(ctx);

  const bySourceScope = new Map<ScopeId, Reference[]>();
  const byTargetDef = new Map<string, Reference[]>();

  let sitesProcessed = 0;
  let referencesEmitted = 0;
  let unresolved = 0;

  const lookupCache = new Map<string, readonly Resolution[]>();

  const totalSites = input.sites.length;

  for (let i = 0; i < totalSites; i++) {
    const site = input.sites[i]!;
    sitesProcessed++;

    const cacheKey = buildCacheKey(site);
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
  }

  // Convert Maps to plain arrays so they survive structured clone back.
  parentPort!.postMessage({
    bySourceScope: Array.from(bySourceScope.entries()),
    byTargetDef: Array.from(byTargetDef.entries()),
    stats: { sitesProcessed, referencesEmitted, unresolved },
  });
}

run().catch((err) => {
  parentPort!.postMessage({ error: String(err), stack: err?.stack });
});
