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
  executeQuery,
  insertNodeToLbug,
  isInvalidUtf8Error,
  repairInvalidUtf8Rows,
} from '../../src/core/lbug/lbug-adapter.js';

const STRICT_UTF8 = new TextDecoder('utf-8', { fatal: true });
const FIXTURE_ID = 'utf8-fixture';
const SELF_HEAL_ID = 'utf8-selfheal';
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

    it('createFTSIndex fails fast on invalid rows during normal analyze (no silent repair)', async () => {
      await executeQuery(badFunctionRow(SELF_HEAL_ID));

      await expect(
        createFTSIndex('Function', 'function_fts_utf8_selftest', ['name', 'content']),
      ).rejects.toThrow(/not valid UTF-8[\s\S]*--force/i);

      // The damaged bytes must stay visible: only --force rebuilds the store.
      const bytes = await readContentBytes(SELF_HEAL_ID);
      expect(() => STRICT_UTF8.decode(bytes)).toThrow();
    });

    it('createFTSIndex repairs invalid rows only when explicitly allowed (--repair-fts)', async () => {
      await expect(
        createFTSIndex('Function', 'function_fts_utf8_selftest', ['name', 'content'], 'porter', {
          allowUtf8Repair: true,
        }),
      ).resolves.toBeUndefined();

      // The offending row is now valid UTF-8, not just skipped.
      const bytes = await readContentBytes(SELF_HEAL_ID);
      expect(() => STRICT_UTF8.decode(bytes)).not.toThrow();

      // The index is queryable (the repaired row is no longer skipped).
      const results = await executeQuery(
        `CALL QUERY_FTS_INDEX('Function', 'function_fts_utf8_selftest', 'const', conjunctive := false) RETURN node.id AS id`,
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
