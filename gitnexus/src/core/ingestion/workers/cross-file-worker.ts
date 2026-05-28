/**
 * cross-file-worker.ts — Worker thread for cross-file edge batch processing.
 *
 * Receives a batch of files + a CompactSymbolIndex snapshot, resolves
 * cross-file references, and returns a CompactEdgeStore via Transferable
 * ArrayBuffers.
 *
 * @module
 */

import { parentPort } from 'node:worker_threads';
import { CompactEdgeStoreBuilder, CompactEdgeKind } from '../graph/compact-edge-store.js';
import {
  CompactSymbolIndex,
  unpackLocation,
  type CompactSymbolIndexSnapshot,
} from '../graph/compact-symbol-index.js';

interface CrossFileWorkerInput {
  readonly files: readonly CrossFileWorkerFile[];
  readonly symbolIndexSnapshot: CompactSymbolIndexSnapshot;
}

interface CrossFileWorkerFile {
  readonly path: string;
  readonly content: string;
  /** Optional pre-computed symbols exported by this file. */
  readonly exportedSymbols?: readonly string[];
}

interface CrossFileWorkerOutput {
  readonly sourceIds: ArrayBuffer;
  readonly targetIds: ArrayBuffer;
  readonly edgeKinds: ArrayBuffer;
  readonly metadataOffsets: ArrayBuffer; // uint32 offsets into metadataBlob per edge
  readonly metadataBlob: ArrayBuffer;
  readonly nodePool: readonly string[];
  readonly edgeCount: number;
}

const port = parentPort;
if (port === null) {
  throw new Error('cross-file-worker must run inside a Worker thread');
}

port.on('message', (input: CrossFileWorkerInput) => {
  try {
    const symbolIndex = CompactSymbolIndex.importSnapshot(input.symbolIndexSnapshot);
    const builder = new CompactEdgeStoreBuilder();

    for (const file of input.files) {
      // Resolve cross-file references for this file.
      // For each exported symbol, look up downstream usages in other files.
      if (file.exportedSymbols) {
        for (const sym of file.exportedSymbols) {
          const locs = symbolIndex.lookup(CompactSymbolIndex.hashSymbol(sym));
          if (locs === undefined) continue;

          for (let i = 0; i < locs.length; i++) {
            const loc = unpackLocation(locs[i]!);
            // Skip self-references (same file).
            // fileId 0 is reserved for the current batch's files; actual
            // file IDs come from the symbol index and need external mapping.
            // For the worker, we emit edges using string node IDs so the
            // main thread can remap after merge.
            builder.addEdgeFromStrings(
              file.path,
              `${loc.fileId}:${loc.localId}`,
              CompactEdgeKind.REFERENCES,
            );
          }
        }
      }

      // Also scan file content for imported symbols and emit IMPORTS edges.
      const importedSymbols = extractImportedSymbols(file.content);
      for (const sym of importedSymbols) {
        const locs = symbolIndex.lookup(CompactSymbolIndex.hashSymbol(sym));
        if (locs === undefined) continue;
        for (let i = 0; i < locs.length; i++) {
          const loc = unpackLocation(locs[i]!);
          builder.addEdgeFromStrings(
            file.path,
            `${loc.fileId}:${loc.localId}`,
            CompactEdgeKind.IMPORTS,
          );
        }
      }
    }

    const store = builder.finalize();

    // Build metadata offset array for uniform Transferable output.
    const metadataOffsets = new Uint32Array(store.edgeCount + 1);
    let metaCursor = 0;
    for (let i = 0; i < store.edgeCount; i++) {
      metadataOffsets[i] = metaCursor;
      const m = store.metadata[i];
      if (m !== undefined) metaCursor += 5; // line(2) + col(2) + conf(1)
    }
    metadataOffsets[store.edgeCount] = metaCursor;

    const metadataBlob = new Uint8Array(metaCursor);
    let blobOff = 0;
    for (let i = 0; i < store.edgeCount; i++) {
      const m = store.metadata[i];
      if (m === undefined) {
        // Sentinel: all 0xFF means absent.
        metadataBlob[blobOff++] = 0xff;
        metadataBlob[blobOff++] = 0xff;
        metadataBlob[blobOff++] = 0xff;
        metadataBlob[blobOff++] = 0xff;
        metadataBlob[blobOff++] = 0xff;
      } else {
        metadataBlob[blobOff++] = m.line & 0xff;
        metadataBlob[blobOff++] = (m.line >>> 8) & 0xff;
        metadataBlob[blobOff++] = m.column & 0xff;
        metadataBlob[blobOff++] = (m.column >>> 8) & 0xff;
        metadataBlob[blobOff++] = Math.min(Math.floor(m.confidence * 255), 255);
      }
    }

    const output: CrossFileWorkerOutput = {
      sourceIds: store.sourceIds.buffer as ArrayBuffer,
      targetIds: store.targetIds.buffer as ArrayBuffer,
      edgeKinds: store.edgeKinds.buffer as ArrayBuffer,
      metadataOffsets: metadataOffsets.buffer as ArrayBuffer,
      metadataBlob: metadataBlob.buffer as ArrayBuffer,
      nodePool: store.nodePool.toArray(),
      edgeCount: store.edgeCount,
    };

    port.postMessage(output, [
      output.sourceIds,
      output.targetIds,
      output.edgeKinds,
      output.metadataOffsets,
      output.metadataBlob,
    ]);
  } catch (err) {
    port.postMessage({
      error: err instanceof Error ? err.message : String(err),
      stack: err instanceof Error ? err.stack : undefined,
    });
  }
});

// ─── Simple import extraction (best-effort regex) ───────────────────────────

function extractImportedSymbols(content: string): string[] {
  const symbols = new Set<string>();
  // TypeScript / ES6: import { a, b } from '...'
  const namedImportRe = /import\s*\{([^}]+)\}\s*from/g;
  let m: RegExpExecArray | null;
  while ((m = namedImportRe.exec(content)) !== null) {
    for (const name of m[1]!.split(',')) {
      const trimmed = name
        .trim()
        .split(/\s+as\s+/)[0]!
        .trim();
      if (trimmed) symbols.add(trimmed);
    }
  }
  // Default import: import X from '...'
  const defaultImportRe = /import\s+(\w+)\s+from/g;
  while ((m = defaultImportRe.exec(content)) !== null) {
    symbols.add(m[1]!.trim());
  }
  // Python: from x import y, z
  const pythonImportRe = /from\s+\S+\s+import\s+([^\n]+)/g;
  while ((m = pythonImportRe.exec(content)) !== null) {
    for (const name of m[1]!.split(',')) {
      const trimmed = name.trim();
      if (trimmed) symbols.add(trimmed);
    }
  }
  return Array.from(symbols);
}
