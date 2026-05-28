/**
 * Serialization helpers for `ScopeResolutionIndexes` → worker-ready format.
 *
 * Replaces function fields (`ownedMembersByOwner`, provider hooks) with
 * flat Maps so the entire bundle survives `v8.serialize` / structured clone.
 */

import type { DefId, Scope, ScopeId, SymbolDefinition } from 'gitnexus-shared';
import type { ScopeResolutionIndexes } from './model/scope-resolution-indexes.js';

export interface MemberSnapshots {
  readonly methods: Array<[string, readonly SymbolDefinition[]]>;
  readonly fields: Array<[string, readonly SymbolDefinition[]]>;
  readonly types: Array<[string, readonly SymbolDefinition[]]>;
}

export interface SerializedRegistryContext {
  readonly scopes: Array<[ScopeId, SerializedScope]>;
  readonly defs: Array<[DefId, SymbolDefinition]>;
  readonly qualifiedNames: Array<[string, readonly DefId[]]>;
  readonly moduleScopes: Array<[string, ScopeId]>;
  readonly methodDispatch: {
    readonly mroByOwnerDefId: Array<[DefId, readonly DefId[]]>;
    readonly implsByInterfaceDefId: Array<[DefId, readonly DefId[]]>;
    readonly mroWithSelfByOwnerDefId: Array<[DefId, readonly DefId[]]>;
    readonly extendsOnlyMroByOwnerDefId?: Array<[DefId, readonly DefId[]]>;
  };
  readonly memberIndex: Array<[string, readonly DefId[]]>;
  readonly language: string;
  readonly hasArityCompatibility: boolean;
  readonly hasConstraintCompatibility: boolean;
}

export interface SerializedScope {
  readonly id: ScopeId;
  readonly parent: ScopeId | null;
  readonly kind: Scope['kind'];
  readonly range: Scope['range'];
  readonly filePath: string;
  readonly bindings: Array<[string, SerializedBindingRef[]]>;
  readonly ownedDefs: DefId[];
  readonly imports: Scope['imports'];
  readonly typeBindings: Array<
    [string, Scope['typeBindings'] extends ReadonlyMap<string, infer V> ? V : never]
  >;
}

export interface SerializedBindingRef {
  readonly defId: DefId;
  readonly origin: 'local' | 'import' | 'namespace' | 'wildcard' | 'reexport';
  readonly via?: Scope['imports'][number];
}

/** Flatten `ScopeResolutionIndexes` into a structured-clone-safe shape. */
export function serializeScopeResolutionIndexes(
  indexes: ScopeResolutionIndexes,
  language: string,
  hasArityCompatibility: boolean,
  hasConstraintCompatibility: boolean,
  memberSnapshots: MemberSnapshots,
): SerializedRegistryContext {
  // 1. defs
  const defs = Array.from(indexes.defs.byId.entries());

  // 2. scopeTree — replace SymbolDefinition references in BindingRef with defId
  const scopes: Array<[ScopeId, SerializedScope]> = [];
  for (const [scopeId, scope] of indexes.scopeTree.byId) {
    const bindings: Array<[string, SerializedBindingRef[]]> = [];
    for (const [name, refs] of scope.bindings) {
      bindings.push([
        name,
        refs.map((r) => ({
          defId: r.def.nodeId,
          origin: r.origin,
          via: r.via,
        })),
      ]);
    }
    const typeBindings: Array<
      [string, Scope['typeBindings'] extends ReadonlyMap<string, infer V> ? V : never]
    > = [];
    for (const [name, ref] of scope.typeBindings) {
      typeBindings.push([name, ref]);
    }
    scopes.push([
      scopeId,
      {
        id: scope.id,
        parent: scope.parent,
        kind: scope.kind,
        range: scope.range,
        filePath: scope.filePath,
        bindings,
        ownedDefs: scope.ownedDefs.map((d) => d.nodeId),
        imports: scope.imports,
        typeBindings,
      },
    ]);
  }

  // 3. qualifiedNames
  const qualifiedNames = Array.from(indexes.qualifiedNames.byQualifiedName.entries());

  // 4. moduleScopes
  const moduleScopes = Array.from(indexes.moduleScopes.byFilePath.entries());

  // 5. methodDispatch
  const methodDispatch: SerializedRegistryContext['methodDispatch'] = {
    mroByOwnerDefId: Array.from(indexes.methodDispatch.mroByOwnerDefId.entries()),
    implsByInterfaceDefId: Array.from(indexes.methodDispatch.implsByInterfaceDefId.entries()),
    mroWithSelfByOwnerDefId: Array.from(indexes.methodDispatch.mroWithSelfByOwnerDefId.entries()),
  };
  if (indexes.methodDispatch.extendsOnlyMroByOwnerDefId) {
    (methodDispatch as any).extendsOnlyMroByOwnerDefId = Array.from(
      indexes.methodDispatch.extendsOnlyMroByOwnerDefId.entries(),
    );
  }

  // 6. memberIndex — build from registry snapshots so we have the
  //    `${ownerNodeId}\x00${memberName}` keys that `ownedMembersByOwner`
  //    needs.  SymbolDefinition has no `name` field, so we cannot derive
  //    this from `defs` alone.
  const memberIndex = new Map<string, DefId[]>();
  for (const snapshot of [memberSnapshots.methods, memberSnapshots.fields, memberSnapshots.types]) {
    for (const [key, defs] of snapshot) {
      const existing = memberIndex.get(key);
      if (existing) {
        for (const d of defs) existing.push(d.nodeId);
      } else {
        memberIndex.set(
          key,
          defs.map((d) => d.nodeId),
        );
      }
    }
  }

  return {
    scopes,
    defs,
    qualifiedNames,
    moduleScopes,
    methodDispatch,
    memberIndex: Array.from(memberIndex.entries()),
    language,
    hasArityCompatibility,
    hasConstraintCompatibility,
  };
}
