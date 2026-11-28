#!/usr/bin/env node
/**
 * Patch tree-sitter <= 0.21 so a grammar node type named `syntax` doesn't break
 * `Parser#setLanguage`.
 *
 * Why: `initializeLanguageNodeClasses()` derives a class name per node type as
 * `camelCase(type, true) + 'Node'` and evaluates `class <Name> extends SyntaxNode`.
 * tree-sitter-proto has a node type literally called `syntax` (the
 * `syntax = "proto3";` statement), so the generated name is `SyntaxNode` — the
 * same identifier as the base class. Inside a class heritage clause the class's
 * own binding shadows the outer one while it is still initialised, so the eval
 * throws:
 *
 *   ReferenceError: Cannot access 'SyntaxNode' before initialization
 *
 * The plugin's smoke test in src/core/group/extractors/grpc-patterns/proto.ts
 * catches that and leaves PROTO_GRPC_PLUGIN = null, silently degrading gRPC
 * contract extraction to the manual string parser.
 *
 * Fix: skip subclass generation for that one name. The loop already assigned
 * `nodeSubclasses[id] = SyntaxNode` before the collision point, so nodes of
 * type `syntax` are plain SyntaxNode instances — which is all the extractor
 * needs (it works off queries/captures, not per-type node classes).
 *
 * The patch is idempotent and a no-op when tree-sitter is absent or already
 * carries the guard. Remove it once the runtime is upgraded to tree-sitter
 * >= 0.22 (the vendored parser.c is generated for ABI 14, i.e. 0.22+, while
 * package.json still pins ^0.21.1 — see README note in proto.ts).
 */
const fs = require('node:fs');
const path = require('node:path');

const MARKER = 'gitnexus: SyntaxNode name collision guard';
const target = path.join(__dirname, '..', 'node_modules', 'tree-sitter', 'index.js');

if (!fs.existsSync(target)) {
  console.log('[patch-tree-sitter] tree-sitter not installed, skipping');
  process.exit(0);
}

const src = fs.readFileSync(target, 'utf8');
if (src.includes(MARKER)) {
  console.log('[patch-tree-sitter] already patched');
  process.exit(0);
}

const anchor = '    const className = camelCase(typeName, true) + \'Node\';\n';
if (!src.includes(anchor)) {
  // tree-sitter changed shape (>= 0.22 removed the eval-based classes).
  console.log('[patch-tree-sitter] anchor not found — runtime differs, nothing to do');
  process.exit(0);
}

const guard =
  '    // ' + MARKER + '\n' +
  '    // A grammar type named `syntax` maps to `SyntaxNode` and would shadow the\n' +
  '    // base class in the eval below (TDZ ReferenceError). Keep the base class.\n' +
  "    if (className === 'SyntaxNode') continue;\n";

fs.writeFileSync(target, src.replace(anchor, anchor + guard));
console.log('[patch-tree-sitter] patched', target);
