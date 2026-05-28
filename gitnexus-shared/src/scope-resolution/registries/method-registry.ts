/**
 * `MethodRegistry` — scope-aware lookup for method / function / constructor
 * dispatch (RFC §4.4; Ring 2 SHARED #917).
 *
 * Thin wrapper over `lookupCore`, specialized for callable kinds:
 *
 *   - `acceptedKinds` = Method / Function / Constructor.
 *   - `useReceiverTypeBinding` is **true** — the type-binding + MRO walk
 *     (Step 2) is the primary evidence path for receiver-dispatched calls.
 *   - `callsite.arity` flows through to `provider.arityCompatibility`
 *     when provided. When the provider is absent, arity evidence is
 *     `unknown` (neutral signal).
 */

import type { Callsite, Resolution, ScopeId } from '../types.js';
import { lookupCore, type CoreLookupParams } from './lookup-core.js';
import type { OwnerScopedContributor, RegistryContext } from './context.js';
import { METHOD_KINDS } from './context.js';

/**
 * Extra per-call parameters that vary across call sites but NOT across
 * registries. Kept as a separate shape so `MethodRegistry.lookup` stays
 * concise while still exposing the explicit-receiver + owner-contributor +
 * arity knobs the RFC algorithm needs.
 */
export interface MethodLookupOptions {
  /** Call-site arity for `provider.arityCompatibility`. */
  readonly callsite?: Callsite;
  /** Explicit receiver (e.g., `user` in `user.save()`). See §4.1. */
  readonly explicitReceiver?: { readonly name: string };
  /** Optional per-owner contributor (Step 3). */
  readonly ownerScopedContributor?: OwnerScopedContributor;
}

export interface MethodRegistry {
  lookup(name: string, scope: ScopeId, options?: MethodLookupOptions): readonly Resolution[];
}

export function buildMethodRegistry(ctx: RegistryContext): MethodRegistry {
  // Reuse the default params object for the overwhelmingly common case
  // where no per-call options are provided. This avoids allocating a new
  // object on every lookup in hot paths.
  const defaultParams: CoreLookupParams = {
    acceptedKinds: METHOD_KINDS,
    useReceiverTypeBinding: true,
    ownerScopedContributor: null,
  };

  return {
    lookup(name: string, scope: ScopeId, options: MethodLookupOptions = {}) {
      const hasOptions =
        options.callsite !== undefined ||
        options.explicitReceiver !== undefined ||
        options.ownerScopedContributor !== undefined;

      if (!hasOptions) {
        return lookupCore(name, scope, defaultParams, ctx);
      }

      const params: CoreLookupParams = {
        acceptedKinds: METHOD_KINDS,
        useReceiverTypeBinding: true,
        ownerScopedContributor: options.ownerScopedContributor ?? null,
        ...(options.callsite !== undefined ? { callsite: options.callsite } : {}),
        ...(options.explicitReceiver !== undefined
          ? { explicitReceiver: options.explicitReceiver }
          : {}),
      };
      return lookupCore(name, scope, params, ctx);
    },
  };
}
