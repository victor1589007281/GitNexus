/**
 * Integration tests: raw byte-level UTF-8 preflight before CREATE_FTS_INDEX
 * and recursive lone-surrogate parameter sanitization at write boundaries.
 *
 * Fixtures combine:
 *  1. Cypher literal `\uD800` / `\uDC00` escapes (LadybugDB parses these into
 *     WTF-8 bytes ED A0 80 / ED B0 80).
 *  2. Genuine on-disk raw-byte corruption injected offline into a closed temp
 *     LadybugDB store file (overlong C0 AF / E0 80 80, WTF-8 ED A0 80, 0xFF,
 *     stray continuation 0x80, truncated E4 B8) — simulating torn pages from
 *     concurrent writers / crash-torn WAL replay.
 */
import fs from 'fs/promises';
import path from 'path';
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createTempDir, type TestDBHandle } from '../helpers/test-db.js';
import { withTestLbugDB, type IndexedDBHandle } from '../helpers/test-indexed-db.js';
import {
  initLbug,
  closeLbug,
  flushWAL,
  createFTSIndex,
  dropFTSIndex,
  executeQuery,
  executePrepared,
  executeWithReusedStatement,
} from '../../src/core/lbug/lbug-adapter.js';
import {
  createSearchFTSIndexes,
  verifySearchFTSIndexes,
} from '../../src/core/search/fts-indexes.js';
import { isValidUtf8Bytes } from '../../src/core/lbug/utf8.js';
import { isAutoRebuildableStoreError } from '../../src/core/run-analyze.js';
import { executeParameterized as poolExecuteParameterized } from '../../src/core/lbug/pool-adapter.js';

const asBytes = (v: unknown): Uint8Array => {
  if (v instanceof Uint8Array) return v;
  const w = v as { data?: number[] } | null | undefined;
  if (w && Array.isArray(w.data)) return Uint8Array.from(w.data);
  throw new Error(`Expected byte array, got ${typeof v}`);
};

const hexOf = (bytes: Uint8Array): string => Buffer.from(bytes).toString('hex');

const readRowBytes = async (table: string, id: string, col: string): Promise<Uint8Array> => {
  const rows = await executeQuery(`MATCH (n:${table} {id: '${id}'}) RETURN encode(n.${col}) AS b`);
  expect(rows.length).toBe(1);
  return asBytes(rows[0].b);
};

const assertTableBytesAllValid = async (table: string): Promise<void> => {
  const rows = await executeQuery(
    `MATCH (n:${table}) RETURN n.id AS id, encode(n.name) AS nameBytes, encode(n.content) AS contentBytes`,
  );
  for (const r of rows) {
    const nb = asBytes(r.nameBytes);
    const cb = asBytes(r.contentBytes);
    expect(isValidUtf8Bytes(nb), `${table}.${String(r.id)}.name bytes ${hexOf(nb)}`).toBe(true);
    expect(isValidUtf8Bytes(cb), `${table}.${String(r.id)}.content bytes ${hexOf(cb)}`).toBe(true);
  }
};

describe('raw byte-level UTF-8 preflight before CREATE_FTS_INDEX', () => {
  let tmpHandle: TestDBHandle | null = null;
  let dbPath = '';

  const FN_SENTINEL = 'SENTINELFNABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ';
  const FILE_SENTINEL =
    'SENTINELFILEABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ';

  /** Same-length byte replacement packed with non-WTF-8 invalid sequences. */
  const buildBadBytes = (len: number): Buffer => {
    const prefix = Buffer.from([
      0xc0,
      0xaf, // overlong '/'
      0xe0,
      0x80,
      0x80, // overlong NUL
      0xed,
      0xa0,
      0x80, // WTF-8 U+D800
      0xff,
      0x80, // invalid 0xFF + stray continuation
      0xe4,
      0xb8, // truncated 3-byte lead + continuation (next byte is ASCII 'R')
    ]);
    const out = Buffer.alloc(len, 0x52); // fill with ASCII 'R'
    prefix.copy(out, 0);
    out[len - 1] = 0x52;
    return out;
  };

  const overwriteNeedleInFile = async (filePath: string, needle: Buffer, bad: Buffer) => {
    let buf: Buffer;
    try {
      buf = await fs.readFile(filePath);
    } catch {
      return;
    }
    let count = 0;
    let off = 0;
    while ((off = buf.indexOf(needle, off)) !== -1) {
      bad.copy(buf, off);
      off += bad.length;
      count++;
    }
    if (count > 0) await fs.writeFile(filePath, buf);
  };

  beforeAll(async () => {
    tmpHandle = await createTempDir('gitnexus-lbug-utf8raw-');
    dbPath = path.join(tmpHandle.dbPath, 'lbug');
    await initLbug(dbPath);

    await executePrepared(
      'CREATE (:Function {id: $id, name: $name, filePath: $fp, content: $c, startLine: 1, endLine: 2})',
      {
        id: 'hex-fn-1',
        name: 'hexfnname',
        fp: 'src/hexfn.ts',
        c: `const ${FN_SENTINEL} = 1;`,
      },
    );
    await executePrepared(
      'CREATE (:Function {id: $id, name: $name, filePath: $fp, content: $c, startLine: 1, endLine: 2})',
      { id: 'emoji-ctrl', name: 'emojicontrolfn', fp: 'src/emoji.ts', c: 'const emoji = "😀🎉";' },
    );
    await executePrepared('CREATE (:File {id: $id, name: $name, filePath: $fp, content: $c})', {
      id: 'hex-file-1',
      name: 'hexfilets',
      fp: 'src/hexfile.ts',
      c: `${FILE_SENTINEL}`,
    });
    await flushWAL();
    await closeLbug();

    // Inject invalid bytes offline into the closed store file (and any sidecars holding them).
    const badFn = buildBadBytes(Buffer.byteLength(FN_SENTINEL));
    const badFile = buildBadBytes(Buffer.byteLength(FILE_SENTINEL));
    expect(isValidUtf8Bytes(badFn)).toBe(false);
    await overwriteNeedleInFile(dbPath, Buffer.from(FN_SENTINEL), badFn);
    await overwriteNeedleInFile(dbPath, Buffer.from(FILE_SENTINEL), badFile);
    for (const suffix of ['.wal', '.shadow']) {
      await overwriteNeedleInFile(dbPath + suffix, Buffer.from(FN_SENTINEL), badFn);
      await overwriteNeedleInFile(dbPath + suffix, Buffer.from(FILE_SENTINEL), badFile);
    }

    await initLbug(dbPath);

    // Sanity: the raw bytes on disk really are invalid UTF-8 now.
    const rawContentBytes = await readRowBytes('Function', 'hex-fn-1', 'content');
    expect(isValidUtf8Bytes(rawContentBytes)).toBe(false);
    expect(Array.from(rawContentBytes)).toEqual(expect.arrayContaining([0xc0, 0xaf, 0xff]));

    // Also insert literal WTF-8 surrogate rows on Method and Class (no FTS index on them yet).
    await executeQuery(
      String.raw`CREATE (:Method {id: 'literal-method-bad', name: 'literalmethodbad', filePath: '/tmp/m.ts', startLine: 1, endLine: 2, content: 'function literalmethodbad() { return "\uD800"; }'})`,
    );
    await executeQuery(
      String.raw`CREATE (:Class {id: 'literal-class-bad', name: 'literalclassbad', filePath: '/tmp/c.ts', startLine: 1, endLine: 2, content: 'class literalclassbad { x = "\uDC00"; }'})`,
    );
  }, 120_000);

  afterAll(async () => {
    await closeLbug().catch(() => {});
    if (tmpHandle) await tmpHandle.cleanup();
  }, 120_000);

  it('default createSearchFTSIndexes repairs raw bad bytes BEFORE native DDL and leaves no 0_ orphans', async () => {
    // Full/incremental analyze calls createSearchFTSIndexes() with no special repair flag.
    await expect(createSearchFTSIndexes()).resolves.toBeUndefined();
    expect(await verifySearchFTSIndexes(executeQuery)).toEqual([]);

    // Every indexed table's name/content bytes are strictly valid UTF-8 now.
    for (const t of ['File', 'Function', 'Method', 'Class', 'Interface']) {
      await assertTableBytesAllValid(t);
    }

    // Repair replaced bad bytes (did not merely skip the row) while keeping surrounding text.
    const repairedContent = await executeQuery(
      `MATCH (n:Function {id: 'hex-fn-1'}) RETURN n.content AS c`,
    );
    expect(String(repairedContent[0].c)).toContain('const');
    expect(String(repairedContent[0].c)).toContain('=');

    // Valid emoji bytes (F0 9F 98 80) were NOT touched by repair or string sanitizers.
    const emojiHex = hexOf(await readRowBytes('Function', 'emoji-ctrl', 'content'));
    expect(emojiHex).toContain('f09f9880');

    // FTS indexes are queryable and find the repaired rows via their ASCII names.
    const qFn = await executeQuery(
      `CALL QUERY_FTS_INDEX('Function', 'function_fts', 'hexfnname', conjunctive := false) RETURN node.id AS id`,
    );
    expect(qFn.map((r) => String(r.id))).toContain('hex-fn-1');
    const qMethod = await executeQuery(
      `CALL QUERY_FTS_INDEX('Method', 'method_fts', 'literalmethodbad', conjunctive := false) RETURN node.id AS id`,
    );
    expect(qMethod.map((r) => String(r.id))).toContain('literal-method-bad');
    const qClass = await executeQuery(
      `CALL QUERY_FTS_INDEX('Class', 'class_fts', 'literalclassbad', conjunctive := false) RETURN node.id AS id`,
    );
    expect(qClass.map((r) => String(r.id))).toContain('literal-class-bad');
    const qFile = await executeQuery(
      `CALL QUERY_FTS_INDEX('File', 'file_fts', 'hexfilets', conjunctive := false) RETURN node.id AS id`,
    );
    expect(qFile.map((r) => String(r.id))).toContain('hex-file-1');

    // Zero un-droppable hidden `0_` tables: every index can be dropped and recreated cleanly.
    const tables = await executeQuery(`CALL show_tables() RETURN name`);
    expect(tables.map((r) => String(r.name)).filter((n) => n.startsWith('0_'))).toEqual([]);

    const defs: Array<[string, string, string[]]> = [
      ['File', 'file_fts', ['name', 'content']],
      ['Function', 'function_fts', ['name', 'content']],
      ['Method', 'method_fts', ['name', 'content']],
      ['Class', 'class_fts', ['name', 'content']],
      ['Interface', 'interface_fts', ['name', 'content']],
    ];
    for (const [table, index, props] of defs) {
      await dropFTSIndex(table, index);
      await createFTSIndex(table, index, props);
    }
    expect(await verifySearchFTSIndexes(executeQuery)).toEqual([]);
  }, 120_000);

  it('severe store damage (>500 bad rows) aborts BEFORE native CREATE_FTS_INDEX with a rebuildable error and zero orphans', async () => {
    // Clean Interface FTS index from previous test so we start with no index.
    await dropFTSIndex('Interface', 'interface_fts');
    const clauses = Array.from(
      { length: 505 },
      (_, i) =>
        String.raw`(:Interface {id: 'cap-${i}', name: 'capiface', filePath: '/tmp/i.ts', startLine: 1, endLine: 2, content: 'x\uD800${i}'})`,
    );
    await executeQuery(`CREATE ${clauses.join(', ')}`);

    let caught: unknown;
    try {
      await createFTSIndex('Interface', 'interface_fts', ['name', 'content']);
    } catch (e) {
      caught = e;
    }
    expect(caught).toBeInstanceOf(Error);
    expect((caught as Error).message).toMatch(/graph store is damaged\/corrupt/);
    expect((caught as Error).message).toMatch(/500/);
    expect((caught as Error).message).not.toMatch(/cannot be built: stored text/);
    expect(isAutoRebuildableStoreError(caught)).toBe(true);

    // Native CREATE_FTS_INDEX never ran → no hidden `0_` orphan blocks clean index creation
    // once rows are removed, and QUERY_FTS_INDEX on interface_fts must not exist yet.
    await expect(
      executeQuery(
        `CALL QUERY_FTS_INDEX('Interface', 'interface_fts', 'capiface', conjunctive := false) RETURN score LIMIT 1`,
      ),
    ).rejects.toThrow();

    // Clean out the massive-damage fixture rows (DETACH DELETE works without LOWER) and recreate.
    await executeQuery(`MATCH (n:Interface) DETACH DELETE n`);
    await expect(
      createFTSIndex('Interface', 'interface_fts', ['name', 'content']),
    ).resolves.toBeUndefined();
  }, 120_000);
});

withTestLbugDB(
  'lbug-utf8-binding',
  (handle: IndexedDBHandle) => {
    describe('deep parameter sanitization at unified write boundaries', () => {
      it('executePrepared strips nested lone surrogates (no U+FFFD from N-API), preserves emoji, stores valid UTF-8', async () => {
        const id = 'bind-prepared-1';
        const rows = await executePrepared(
          `CREATE (:Function {id: $p.id, name: $p.name, filePath: $fp, content: $p.content, startLine: 1, endLine: 2})
           RETURN $tags AS tags, $extra AS extra`,
          {
            p: {
              id,
              name: 'bindprepared\uD800fn',
              content: 'a\uD800b\uDC00c 😀 😀 end',
            },
            fp: 'src/\uD800bind.ts',
            tags: ['x\uD800', 'ok\uDC00', '😀'],
            extra: { nested: ['\uD800keep', 'deep\uDFFF'], deep: { leaf: '\uDC00leaf' } },
          },
        );
        // N-API alone would have produced U+FFFD for lone surrogates; our sanitizer strips them.
        expect(rows[0].tags).toEqual(['x', 'ok', '😀']);
        expect(rows[0].extra).toEqual({ nested: ['keep', 'deep'], deep: { leaf: 'leaf' } });

        const contentBytes = await readRowBytes('Function', id, 'content');
        expect(isValidUtf8Bytes(contentBytes)).toBe(true);
        expect(hexOf(contentBytes)).toContain('f09f9880');
        const cRows = await executeQuery(
          `MATCH (n:Function {id: '${id}'}) RETURN n.content AS c, n.name AS n, n.filePath AS fp`,
        );
        expect(cRows[0].c).toBe('abc 😀 😀 end');
        expect(cRows[0].n).toBe('bindpreparedfn');
        expect(cRows[0].fp).toBe('src/bind.ts');
      });

      it('executeWithReusedStatement sanitizes every row across sub-batches of 4', async () => {
        const paramsList = Array.from({ length: 9 }, (_, i) => ({
          id: `bind-batch-${i}`,
          name: `batchfn${i}\uD800`,
          filePath: `src/b${i}.ts`,
          content: `row${i} \uD800${i}\uDC00😀`,
        }));
        await executeWithReusedStatement(
          'CREATE (:Function {id: $id, name: $name, filePath: $filePath, content: $content, startLine: 1, endLine: 2})',
          paramsList,
        );

        const rows = await executeQuery(
          `MATCH (n:Function) WHERE n.id STARTS WITH 'bind-batch-' RETURN n.id AS id, n.content AS c, encode(n.content) AS b`,
        );
        expect(rows.length).toBe(9);
        for (const r of rows) {
          const i = Number(String(r.id).split('-').pop());
          expect(isValidUtf8Bytes(asBytes(r.b))).toBe(true);
          expect(r.c).toBe(`row${i} ${i}😀`);
        }
      });

      it('pool-adapter executeParameterized deep-sanitizes params and stores valid UTF-8 bytes', async () => {
        const returned = await poolExecuteParameterized(
          handle.repoId,
          'RETURN $s AS s, $obj AS obj, $list AS list',
          {
            s: 'x\uD800y\uDC00',
            obj: { k: '\uD800k' },
            list: ['\uDC00v', '😀\uD800'],
          },
        );
        expect(returned[0].s).toBe('xy');
        expect(returned[0].obj).toEqual({ k: 'k' });
        expect(returned[0].list).toEqual(['v', '😀']);

        await executePrepared(
          'CREATE (:Function {id: $id, name: $name, filePath: $fp, content: $c, startLine: 1, endLine: 2})',
          { id: 'pool-bind-1', name: 'poolbindfn', fp: 'src/p.ts', c: 'init' },
        );
        await poolExecuteParameterized(
          handle.repoId,
          'MATCH (n:Function {id: $id}) SET n.content = $c',
          { id: 'pool-bind-1', c: 'pool\uD800content😀' },
        );
        const bytes = await readRowBytes('Function', 'pool-bind-1', 'content');
        expect(isValidUtf8Bytes(bytes)).toBe(true);
        expect(hexOf(bytes)).toContain('f09f9880');
      });
    });
  },
  { poolAdapter: true },
);
