import Parser from 'tree-sitter';
import CPP from 'tree-sitter-cpp';
import fs from 'fs';
import path from 'path';

const parser = new Parser();
parser.setLanguage(CPP.default || CPP);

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

const files = [...walk(repoDir)];
let errorRoots = 0;
let total = 0;
const sample = files.slice(0, 500);

for (const file of sample) {
  const content = fs.readFileSync(file, 'utf-8');
  if (content.length > 256 * 1024) continue;
  try {
    const tree = parser.parse(content);
    total++;
    if (tree.rootNode.type === 'ERROR') {
      errorRoots++;
    }
  } catch (e) {
    console.error(`Failed to parse ${file}: ${e.message}`);
  }
}

console.log(
  `Total checked: ${total}, ERROR roots: ${errorRoots}, rate: ${((errorRoots / total) * 100).toFixed(1)}%`,
);
