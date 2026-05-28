import Parser from 'tree-sitter';
import CPP from 'tree-sitter-cpp';
import fs from 'fs';

const sourceText = fs.readFileSync(
  '/home/victor/base/git/others/percona-server/sql/item.cc',
  'utf8',
);
console.log('File size:', sourceText.length, 'bytes');

const parser = new Parser();
parser.setLanguage(CPP);

const input = (index) => {
  if (index >= sourceText.length) return null;
  return sourceText.slice(index, index + 16 * 1024);
};

const t0 = Date.now();
const tree = parser.parse(input);
const t1 = Date.now();
console.log('Parse time:', t1 - t0, 'ms');

const queryText = fs.readFileSync(
  '/home/victor/base/git/others/gitnexus/gitnexus/src/core/ingestion/languages/cpp/query.ts',
  'utf8',
);
const match = queryText.match(/const CPP_SCOPE_QUERY = \`([^\`]+)\`/);
const queryStr = match[1];

const t2 = Date.now();
const query = new Parser.Query(CPP, queryStr);
const matches = query.matches(tree.rootNode);
const t3 = Date.now();
console.log('Query time:', t3 - t2, 'ms');
console.log('Matches:', matches.length);

// Simulate emitCppInheritanceCaptures walk
const t4 = Date.now();
let count = 0;
const stack = [tree.rootNode];
while (stack.length > 0) {
  const node = stack.pop();
  if (node.type === 'class_specifier' || node.type === 'struct_specifier') {
    count++;
  }
  for (let i = 0; i < node.childCount; i++) {
    const child = node.child(i);
    if (child !== null) stack.push(child);
  }
}
const t5 = Date.now();
console.log('AST walk time:', t5 - t4, 'ms');
console.log('Class/struct nodes:', count);
