#!/usr/bin/env node
/**
 * Diagnostic: test extractParsedFile with preprocessed content + tree,
 * matching the worker path exactly.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

const { extractParsedFile } = await import(
  path.join(__dirname, 'gitnexus/dist/core/ingestion/scope-extractor-bridge.js')
);
const { getProvider } = await import(
  path.join(__dirname, 'gitnexus/dist/core/ingestion/languages/index.js')
);
const { parseSourceSafe } = await import(
  path.join(__dirname, 'gitnexus/dist/core/tree-sitter/safe-parse.js')
);
const { getCppParser } = await import(
  path.join(__dirname, 'gitnexus/dist/core/ingestion/languages/cpp/query.js')
);
const { getTreeSitterBufferSize } = await import(
  path.join(__dirname, 'gitnexus/dist/core/ingestion/constants.js')
);

const REPO = '/home/victor/base/git/others/percona-server';

function findCppFiles(dir, out = []) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (entry.isDirectory() && entry.name !== '.git') {
      findCppFiles(path.join(dir, entry.name), out);
    } else if (entry.isFile() && /\.(cpp|cc|cxx|h|hpp|hxx|c)$/.test(entry.name)) {
      out.push(path.join(dir, entry.name));
    }
  }
  return out;
}

console.log('Scanning for C++ files...');
const allFiles = findCppFiles(REPO);
console.log(`Found ${allFiles.length} C++ files`);

// Sample 500 files evenly
const sampleSize = Math.min(500, allFiles.length);
const step = Math.max(1, Math.floor(allFiles.length / sampleSize));
const sample = [];
for (let i = 0; i < allFiles.length && sample.length < sampleSize; i += step) {
  sample.push(allFiles[i]);
}

let undefinedReturns = 0;
let definedReturns = 0;
let emptyContent = 0;
let largeFile = 0;
let extractScopeException = 0;
let emptyCaptures = 0;
let treeErrors = 0;
let exceptionMessages = new Map();

const provider = getProvider('cpp');
const preprocess = provider.preprocessSource ?? ((s) => s);

for (const fp of sample) {
  const content = fs.readFileSync(fp, 'utf-8');
  if (content.trim().length === 0) {
    emptyContent++;
    undefinedReturns++;
    continue;
  }
  if (content.length > 256 * 1024) {
    largeFile++;
    undefinedReturns++;
    continue;
  }

  const parseContent = preprocess(content, fp);

  let tree;
  try {
    tree = parseSourceSafe(getCppParser(), parseContent, undefined, {
      bufferSize: getTreeSitterBufferSize(parseContent),
    });
  } catch (e) {
    extractScopeException++;
    undefinedReturns++;
    exceptionMessages.set(
      'tree-parse: ' + e.message,
      (exceptionMessages.get('tree-parse: ' + e.message) || 0) + 1,
    );
    continue;
  }

  if (tree.rootNode.type === 'ERROR') {
    treeErrors++;
    undefinedReturns++;
    continue;
  }

  try {
    const result = extractParsedFile(provider, parseContent, fp, undefined, tree);
    if (result === undefined) {
      undefinedReturns++;
      // Try again without tree to see if it makes a difference
      const result2 = extractParsedFile(provider, parseContent, fp);
      if (result2 !== undefined) {
        emptyCaptures++;
      }
    } else {
      definedReturns++;
    }
  } catch (e) {
    extractScopeException++;
    undefinedReturns++;
    const msg = e.message;
    exceptionMessages.set(msg, (exceptionMessages.get(msg) || 0) + 1);
  }
}

console.log('\n--- Results (worker-simulated path) ---');
console.log(`Sample size: ${sample.length}`);
console.log(
  `Defined (ParsedFile): ${definedReturns} (${((definedReturns / sample.length) * 100).toFixed(1)}%)`,
);
console.log(
  `Undefined: ${undefinedReturns} (${((undefinedReturns / sample.length) * 100).toFixed(1)}%)`,
);
console.log(`  - Empty content: ${emptyContent}`);
console.log(`  - >256KB: ${largeFile}`);
console.log(`  - Tree parse errors: ${extractScopeException}`);
console.log(`  - ERROR roots: ${treeErrors}`);
console.log(`  - Empty captures (tree path undefined but no-tree defined): ${emptyCaptures}`);
for (const [msg, count] of exceptionMessages) {
  console.log(`    "${msg}": ${count}`);
}
