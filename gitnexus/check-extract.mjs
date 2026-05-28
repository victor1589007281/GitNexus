import { getProvider } from './src/core/ingestion/languages/index.js';
import { extractParsedFile } from './src/core/ingestion/scope-extractor-bridge.js';
import fs from 'fs';
import path from 'path';

const repoDir = '/home/victor/base/git/others/percona-server';
const exts = ['.cc', '.cpp', '.h', '.hpp'];

function* walk(dir) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (entry.isDirectory() && !entry.name.startsWith('.')) {
      yield* walk(path.join(dir, entry.name));
    } else if (entry.isFile() && exts.some((e) => entry.name.endsWith(e))) {
      yield path.join(dir, entry.name);
    }
  }
}

const files = [...walk(repoDir)].filter((f) => fs.statSync(f).size <= 256 * 1024);
const sample = files.slice(0, 200);

const provider = getProvider('cpp');
let success = 0;
let undefinedResult = 0;
let errorResult = 0;
let emptyCaptures = 0;

for (const file of sample) {
  const content = fs.readFileSync(file, 'utf-8');
  try {
    const result = extractParsedFile(provider, content, file, (msg) => {
      if (msg.includes('skipped')) return;
      console.log(`WARN: ${msg}`);
    });
    if (result !== undefined) {
      success++;
    } else {
      undefinedResult++;
    }
  } catch (err) {
    errorResult++;
    console.log(`ERROR: ${file}: ${err.message}`);
  }
}

console.log(`\nTotal: ${sample.length}`);
console.log(`Success: ${success}`);
console.log(`Undefined: ${undefinedResult}`);
console.log(`Errors: ${errorResult}`);
console.log(`Success rate: ${((success / sample.length) * 100).toFixed(1)}%`);
