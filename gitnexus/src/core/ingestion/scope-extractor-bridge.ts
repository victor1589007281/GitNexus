/**
 * Bridge between a language provider's `emitScopeCaptures` hook and the
 * `ScopeExtractor` (RFC #909 Ring 2 PKG #920).
 *
 * Extracted into its own module so it can be imported by test code
 * without pulling in `parse-worker.ts` — which has a top-level
 * `parentPort!.on('message', ...)` call that assumes a worker-thread
 * context and throws on direct import.
 *
 * The bridge:
 *
 *   1. Short-circuits when the provider has NOT implemented
 *      `emitScopeCaptures`. Returns `undefined`; zero work done. This is
 *      the state of every language today — `ParsedFile` production stays
 *      dormant until a language migrates.
 *   2. Short-circuits empty / whitespace-only files. There is no scope
 *      content to extract, and some tree-sitter queries do not match an
 *      otherwise valid empty root node.
 *   3. Invokes the hook + feeds its output to `ScopeExtractor.extract`.
 *   4. **Swallows exceptions from either side.** A failure here returns
 *      `undefined` and emits a warning via `onWarn`; legacy parsing on
 *      the same file continues unaffected by the scope-extraction miss.
 *      Scope-based resolution is the new path under construction — it
 *      must not destabilize the legacy DAG.
 */

import type { ParsedFile } from 'gitnexus-shared';
import { extract as extractScope } from './scope-extractor.js';
import type { LanguageProvider } from './language-provider.js';

import { logger } from '../logger.js';
/** Callback used to report scope-extraction warnings to the host (worker or direct). */
export type ScopeBridgeWarn = (message: string) => void;

/**
 * Produce a `ParsedFile` for the given file, or `undefined` when the
 * provider hasn't migrated / the extractor throws. Never propagates
 * exceptions.
 */
const DEFAULT_MAX_SCOPE_FILE_SIZE_KB = 256;

function getMaxScopeFileSizeBytes(): number {
  const env = process.env.GITNEXUS_MAX_SCOPE_FILE_SIZE_KB;
  const kb = env !== undefined ? parseInt(env, 10) : DEFAULT_MAX_SCOPE_FILE_SIZE_KB;
  return Number.isNaN(kb) ? DEFAULT_MAX_SCOPE_FILE_SIZE_KB * 1024 : kb * 1024;
}

export function extractParsedFile(
  provider: LanguageProvider,
  sourceText: string,
  filePath: string,
  onWarn?: ScopeBridgeWarn,
  cachedTree?: unknown,
): ParsedFile | undefined {
  if (provider.emitScopeCaptures === undefined) return undefined;
  if (sourceText.trim().length === 0) return undefined;

  const maxBytes = getMaxScopeFileSizeBytes();
  if (sourceText.length > maxBytes) {
    const message = `scope extraction skipped for ${filePath} (${(sourceText.length / 1024).toFixed(0)}KB > ${(maxBytes / 1024).toFixed(0)}KB threshold). Set GITNEXUS_MAX_SCOPE_FILE_SIZE_KB to override.`;
    if (onWarn !== undefined) onWarn(message);
    logger.warn(message);
    return undefined;
  }
  try {
    const captures = provider.emitScopeCaptures(sourceText, filePath, cachedTree);
    // Empty captures means the file is unparseable (e.g. tree-sitter ERROR root)
    // or has no extractable content. Skip it rather than creating a useless
    // synthetic ParsedFile that wastes time in scopeResolution.
    if (captures.length === 0) {
      return undefined;
    }
    return extractScope(captures, filePath, provider);
  } catch (err) {
    const message = `scope extraction failed for ${filePath}: ${
      err instanceof Error ? err.message : String(err)
    }`;
    if (onWarn !== undefined) onWarn(message);
    logger.warn(message);
    return undefined;
  }
}
