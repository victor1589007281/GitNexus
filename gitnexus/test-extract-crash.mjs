import Parser from 'tree-sitter';
import CPP from 'tree-sitter-cpp';
import fs from 'node:fs';
import path from 'node:path';
import { getProvider } from '/home/victor/base/git/others/gitnexus/gitnexus/dist/core/ingestion/languages/index.js';
import { extractParsedFile } from '/home/victor/base/git/others/gitnexus/gitnexus/dist/core/ingestion/scope-extractor-bridge.js';
import { getLanguageFromFilename } from 'gitnexus-shared';
import { fileURLToPath } from 'node:url';

const parser = new Parser();
parser.setLanguage(CPP);

const repoPath = '/home/victor/base/git/others/percona-server';
const files = [];

function findFiles(dir) {
  for (const entry of fs.readdirSync(dir)) {
    const full = path.join(dir, entry);
    const stat = fs.statSync(full);
    if (stat.isDirectory()) {
      if (entry === '.git' || entry === 'node_modules' || entry === 'build') continue;
      findFiles(full);
    } else if (/\.(cpp|cc|h|hpp)$/.test(entry)) {
      files.push(full);
    }
  }
}

findFiles(repoPath);
console.log(`Found ${files.length} C++ files`);

const provider = getProvider('c++');
let count = 0;
for (const filePath of files) {
  count++;
  if (count % 100 === 0) {
    console.log(`Progress: ${count}/${files.length} - ${filePath}`);
  }
  try {
    const content = fs.readFileSync(filePath, 'utf8');
    if (content.trim().length === 0) continue;
    const tree = parser.parse(content);
    extractParsedFile(provider, content, filePath, (msg) => {}, tree);
    tree.delete();
  } catch (err) {
    console.error(`JS ERROR on ${filePath}: ${err.message}`);
  }
}
console.log('Done - no native crash');
