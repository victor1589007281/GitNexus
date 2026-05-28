#!/usr/bin/env node
/**
 * Diagnostic: test extractParsedFile (full path) on a sample of Percona
 * C++ files to understand why the pre-extracted cache hit rate is ~6%.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

// Import from compiled dist (inside gitnexus/ subdir)
const { extractParsedFile } = await import(
  path.join(__dirname, 'gitnexus/dist/core/ingestion/scope-extractor-bridge.js')
);
const { getProvider } = await import(
  path.join(__dirname, 'gitnexus/dist/core/ingestion/languages/index.js')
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

// Sample 200 files evenly
const sampleSize = Math.min(200, allFiles.length);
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
let exceptionMessages = new Map();

const provider = getProvider('cpp');
console.log('Provider:', provider?.id, 'emitScopeCaptures:', typeof provider?.emitScopeCaptures);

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
  try {
    const result = extractParsedFile(provider, content, fp);
    if (result === undefined) {
      undefinedReturns++;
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

console.log('\n--- Results ---');
console.log(`Sample size: ${sample.length}`);
console.log(
  `Defined (ParsedFile): ${definedReturns} (${((definedReturns / sample.length) * 100).toFixed(1)}%)`,
);
console.log(
  `Undefined: ${undefinedReturns} (${((undefinedReturns / sample.length) * 100).toFixed(1)}%)`,
);
console.log(`  - Empty content: ${emptyContent}`);
console.log(`  - >256KB: ${largeFile}`);
console.log(`  - Exceptions in extractScope: ${extractScopeException}`);
for (const [msg, count] of exceptionMessages) {
  console.log(`    "${msg}": ${count}`);
}
