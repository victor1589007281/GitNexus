/**
 * A C++ file whose ROOT node is ERROR never becomes a useful ParsedFile: the
 * scope query still walks whatever tree-sitter recovered and emits matches that
 * no scope anchors. `emitCppScopeCaptures` bails out immediately in that case
 * instead of paying the query + post-processing cost on garbage.
 *
 * Binary content is the reliable way to make tree-sitter-cpp produce an ERROR
 * root — a wall of nonsense text still parses into a `translation_unit` full of
 * ERROR *children*, which stays on the normal path.
 */
import { describe, it, expect } from 'vitest';
import { emitCppScopeCaptures } from '../../src/core/ingestion/languages/cpp/captures.js';
import { getCppParser } from '../../src/core/ingestion/languages/cpp/query.js';

const BINARY_SOURCE = String.fromCharCode(
  ...Array.from({ length: 20_000 }, (_, i) => 1 + ((i * 37) % 255)),
);

describe('C++ capture extraction on an unparseable file', () => {
  it('produces a root-level ERROR for binary content (fixture sanity)', () => {
    const tree = getCppParser().parse(BINARY_SOURCE);
    expect(tree.rootNode.type).toBe('ERROR');
  });

  it('returns no captures instead of walking the ERROR root', () => {
    // Cached-tree path (what the parse worker uses) and fresh-parse path must
    // agree, otherwise the guard only covers one of them.
    const tree = getCppParser().parse(BINARY_SOURCE);
    expect(emitCppScopeCaptures(BINARY_SOURCE, 'binary.cpp', tree)).toEqual([]);
    expect(emitCppScopeCaptures(BINARY_SOURCE, 'binary-fresh.cpp')).toEqual([]);
  });

  it('still captures valid C++ that merely contains error recovery nodes', () => {
    const source = 'namespace N { struct S { void f(); }; }\n@@@ not c++ @@@\n';
    const captures = emitCppScopeCaptures(source, 'recovered.cpp');
    expect(captures.length).toBeGreaterThan(0);
  });
});
