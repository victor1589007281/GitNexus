/**
 * Integration Tests: invalid-UTF-8 self-repair for FTS index builds
 *
 * Reproduces the `Runtime exception: Failed calling LOWER: Invalid UTF-8.`
 * failure that aborted incremental analyze runs (and left the
 * `incrementalInProgress` flag behind, forcing a full rebuild on the next
 * run). A VARCHAR whose bytes are not valid UTF-8 makes the FTS stemmer's
 * `lower()` throw — the incremental writeback cannot rewrite rows belonging
 * to unchanged files, so the index build must repair them in place.
 *
 * Fixture: LadybugDB's Cypher parser turns a `\uD800` string-escape into
 * WTF-8 bytes (ED A0 80), which is exactly how an invalid VARCHAR can exist
 * in the store even though CSV COPY validates UTF-8.
 */
import { describe, it, expect } from 'vitest';
import { withTestLbugDB } from '../helpers/test-indexed-db.js';
import {
  createFTSIndex,
  dropFTSIndex,
  executeQuery,
  insertNodeToLbug,
  isInvalidUtf8Error,
  repairInvalidUtf8Rows,
} from '../../src/core/lbug/lbug-adapter.js';

const STRICT_UTF8 = new TextDecoder('utf-8', { fatal: true });
const FIXTURE_ID = 'utf8-fixture';
const SELF_HEAL_ID = 'utf8-selfheal';
const EXPLICIT_OPT_ID = 'utf8-explicit-opt';
const ESCAPE_VALUE_ID = 'utf8-escape-value';

/** A Function row whose `content` contains the lone-surrogate escape \uD800. */
const badFunctionRow = (id: string): string =>
  String.raw`CREATE (:Function {id: '${id}', name: '${id}', filePath: '/tmp/utf8.ts', startLine: 1, endLine: 2, isExported: false, content: 'const s = "abc\uD800def";', description: ''})`;

const readContentBytes = async (id: string): Promise<Uint8Array> => {
  const rows = await executeQuery(
    `MATCH (n:Function {id: '${id}'}) RETURN encode(n.content) AS bytes`,
  );
  const bytes = rows[0]?.bytes;
  if (bytes instanceof Uint8Array) return bytes;
  return Uint8Array.from((bytes as { data: number[] }).data);
};

describe('isInvalidUtf8Error', () => {
  it('matches the engine message', () => {
    expect(
      isInvalidUtf8Error(new Error('Runtime exception: Failed calling LOWER: Invalid UTF-8.')),
    ).toBe(true);
    expect(isInvalidUtf8Error('Failed calling lower: Invalid UTF-8.')).toBe(true);
    expect(isInvalidUtf8Error(new Error('FTS extension unavailable'))).toBe(false);
  });
});

withTestLbugDB('lbug-fts-invalid-utf8', () => {
  describe('invalid-UTF-8 rows in FTS-indexed columns', () => {
    it('stores WTF-8 bytes for a lone-surrogate escape (fixture sanity)', async () => {
      await executeQuery(badFunctionRow(FIXTURE_ID));

      const bytes = await readContentBytes(FIXTURE_ID);
      expect(Array.from(bytes)).toEqual(
        expect.arrayContaining([0xed, 0xa0, 0x80]), // WTF-8 encoding of U+D800
      );
      expect(() => STRICT_UTF8.decode(bytes)).toThrow();
    });

    it('repairInvalidUtf8Rows rewrites invalid bytes to U+FFFD', async () => {
      const result = await repairInvalidUtf8Rows('Function', ['name', 'content']);

      expect(result.table).toBe('Function');
      expect(result.repaired).toBeGreaterThanOrEqual(1);
      expect(result.scanned).toBeGreaterThanOrEqual(1);

      const bytes = await readContentBytes(FIXTURE_ID);
      expect(() => STRICT_UTF8.decode(bytes)).not.toThrow();
      const rows = await executeQuery(
        `MATCH (n:Function {id: '${FIXTURE_ID}'}) RETURN n.content AS content`,
      );
      expect(rows[0]?.content).toContain('abc���def');
    });

    it('createFTSIndex preflights and repairs invalid rows by default BEFORE native CREATE_FTS_INDEX', async () => {
      await executeQuery(badFunctionRow(SELF_HEAL_ID));

      // Must NOT throw `cannot be built: stored text ...` and must NOT hit native
      // CREATE_FTS_INDEX while bad bytes are still stored (which would create
      // un-droppable `0_<index>_appears_info` tables).
      await expect(
        createFTSIndex('Function', 'function_fts_utf8_selftest', ['name', 'content']),
      ).resolves.toBeUndefined();

      const bytes = await readContentBytes(SELF_HEAL_ID);
      expect(() => STRICT_UTF8.decode(bytes)).not.toThrow();

      const results = await executeQuery(
        `CALL QUERY_FTS_INDEX('Function', 'function_fts_utf8_selftest', 'const', conjunctive := false) RETURN node.id AS id`,
      );
      expect(results.length).toBeGreaterThanOrEqual(1);

      // Prove no un-droppable `0_` orphan table poisoned this index name:
      // dropping and recreating a clean index must succeed end-to-end.
      await dropFTSIndex('Function', 'function_fts_utf8_selftest');
      await createFTSIndex('Function', 'function_fts_utf8_selftest', ['name', 'content']);
    });

    it('createFTSIndex with allowUtf8Repair: true (explicit repair path) also succeeds and repairs', async () => {
      // Use Method (no pre-existing FTS index): LadybugDB's FTS insert trigger
      // rejects WTF-8 literals with `Invalid UTF8-encoded string` when an FTS
      // index already exists on the same table.
      await executeQuery(
        String.raw`CREATE (:Method {id: '${EXPLICIT_OPT_ID}', name: '${EXPLICIT_OPT_ID}', filePath: '/tmp/utf8.ts', startLine: 1, endLine: 2, content: 'const m = "abc\uD800xyz";'})`,
      );

      await expect(
        createFTSIndex('Method', 'method_fts_utf8_explicit', ['name', 'content'], 'porter', {
          allowUtf8Repair: true,
        }),
      ).resolves.toBeUndefined();

      // The offending row is now valid UTF-8, not just skipped.
      const bytesRows = await executeQuery(
        `MATCH (n:Method {id: '${EXPLICIT_OPT_ID}'}) RETURN encode(n.content) AS bytes`,
      );
      const raw = bytesRows[0]?.bytes;
      const bytes =
        raw instanceof Uint8Array ? raw : Uint8Array.from((raw as { data: number[] }).data);
      expect(() => STRICT_UTF8.decode(bytes)).not.toThrow();

      // The index is queryable (the repaired row is no longer skipped).
      const results = await executeQuery(
        `CALL QUERY_FTS_INDEX('Method', 'method_fts_utf8_explicit', 'const', conjunctive := false) RETURN node.id AS id`,
      );
      expect(results.length).toBeGreaterThanOrEqual(1);
    });

    it('insertNodeToLbug strips lone surrogates before writing a Cypher literal', async () => {
      const inserted = await insertNodeToLbug('Function', {
        id: ESCAPE_VALUE_ID,
        name: ESCAPE_VALUE_ID,
        filePath: '/tmp/utf8.ts',
        startLine: 1,
        endLine: 2,
        isExported: false,
        content: 'const s = "abc\uD800def";',
        description: '',
      });

      expect(inserted).toBe(true);
      const bytes = await readContentBytes(ESCAPE_VALUE_ID);
      expect(() => STRICT_UTF8.decode(bytes)).not.toThrow();
    });
  });
});
