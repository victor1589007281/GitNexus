/**
 * Unit tests for strict raw-byte UTF-8 validation (`isValidUtf8Bytes`),
 * lone-surrogate-safe string cleaning (`sanitizeUTF8`), recursive parameter
 * sanitization (`deepSanitizeParams`), and the automatic store-rebuild error
 * classifier (`isAutoRebuildableStoreError`).
 */
import { describe, it, expect } from 'vitest';
import {
  isValidUtf8Bytes,
  sanitizeUTF8,
  decodeUtf8Lossy,
  deepSanitizeParams,
} from '../../src/core/lbug/utf8.js';
import { isAutoRebuildableStoreError } from '../../src/core/run-analyze.js';

describe('isValidUtf8Bytes — strict RFC 3629 raw byte preflight', () => {
  it('rejects WTF-8 surrogate encodings (ED A0..BF 80..BF)', () => {
    expect(isValidUtf8Bytes(Uint8Array.from([0xed, 0xa0, 0x80]))).toBe(false); // U+D800
    expect(isValidUtf8Bytes(Uint8Array.from([0xed, 0xaf, 0xbf]))).toBe(false); // U+DBFF
    expect(isValidUtf8Bytes(Uint8Array.from([0xed, 0xb0, 0x80]))).toBe(false); // U+DC00
    expect(isValidUtf8Bytes(Uint8Array.from([0xed, 0xbf, 0xbf]))).toBe(false); // U+DFFF
    // Mixed inside otherwise-valid ASCII
    expect(isValidUtf8Bytes(Uint8Array.from([0x61, 0x62, 0xed, 0xa0, 0x80, 0x63]))).toBe(false);
  });

  it('rejects overlong 2-, 3- and 4-byte encodings', () => {
    expect(isValidUtf8Bytes(Uint8Array.from([0xc0, 0xaf]))).toBe(false); // overlong '/'
    expect(isValidUtf8Bytes(Uint8Array.from([0xc0, 0x80]))).toBe(false); // overlong NUL
    expect(isValidUtf8Bytes(Uint8Array.from([0xc1, 0xbf]))).toBe(false); // 0x7F overlong
    expect(isValidUtf8Bytes(Uint8Array.from([0xe0, 0x80, 0x80]))).toBe(false); // overlong NUL 3-byte
    expect(isValidUtf8Bytes(Uint8Array.from([0xe0, 0x9f, 0xbf]))).toBe(false); // 0x7FF overlong
    expect(isValidUtf8Bytes(Uint8Array.from([0xf0, 0x80, 0x80, 0x80]))).toBe(false); // 4-byte overlong
    expect(isValidUtf8Bytes(Uint8Array.from([0xf0, 0x8f, 0xbf, 0xbf]))).toBe(false); // 0xFFFF overlong
  });

  it('rejects stray continuation bytes and invalid lead bytes', () => {
    expect(isValidUtf8Bytes(Uint8Array.from([0x80]))).toBe(false);
    expect(isValidUtf8Bytes(Uint8Array.from([0xbf]))).toBe(false);
    expect(isValidUtf8Bytes(Uint8Array.from([0x61, 0x80]))).toBe(false);
    expect(isValidUtf8Bytes(Uint8Array.from([0xff]))).toBe(false);
    expect(isValidUtf8Bytes(Uint8Array.from([0xfe]))).toBe(false);
  });

  it('rejects truncated sequences', () => {
    expect(isValidUtf8Bytes(Uint8Array.from([0xe4, 0xb8]))).toBe(false); // 中 missing 3rd byte
    expect(isValidUtf8Bytes(Uint8Array.from([0xf0, 0x9f, 0x98]))).toBe(false); // 😀 missing 4th byte
    expect(isValidUtf8Bytes(Uint8Array.from([0xc3]))).toBe(false); // 2-byte missing continuation
    expect(isValidUtf8Bytes(Uint8Array.from([0xe4, 0x41, 0xb8]))).toBe(false); // non-continuation byte inside
  });

  it('rejects code points above U+10FFFF (F4 90.., F5..F7)', () => {
    expect(isValidUtf8Bytes(Uint8Array.from([0xf4, 0x90, 0x80, 0x80]))).toBe(false); // U+110000
    expect(isValidUtf8Bytes(Uint8Array.from([0xf5, 0x80, 0x80, 0x80]))).toBe(false);
  });

  it('accepts valid ASCII, CJK, emoji and exact boundary sequences', () => {
    expect(isValidUtf8Bytes(new TextEncoder().encode(''))).toBe(true);
    expect(isValidUtf8Bytes(new TextEncoder().encode('hello world'))).toBe(true);
    expect(isValidUtf8Bytes(new TextEncoder().encode('中文内容'))).toBe(true);
    expect(isValidUtf8Bytes(new TextEncoder().encode('emoji 😀 🎉'))).toBe(true);
    expect(isValidUtf8Bytes(Uint8Array.from([0xc2, 0x80]))).toBe(true); // U+0080 min 2-byte
    expect(isValidUtf8Bytes(Uint8Array.from([0xdf, 0xbf]))).toBe(true); // U+07FF max 2-byte
    expect(isValidUtf8Bytes(Uint8Array.from([0xed, 0x9f, 0xbf]))).toBe(true); // U+D7FF max before surrogates
    expect(isValidUtf8Bytes(Uint8Array.from([0xee, 0x80, 0x80]))).toBe(true); // U+E000 first after surrogates
    expect(isValidUtf8Bytes(Uint8Array.from([0xf4, 0x8f, 0xbf, 0xbf]))).toBe(true); // U+10FFFF max
  });

  it('decodes lossy to a string that itself passes strict byte validation', () => {
    const bad = Uint8Array.from([0x61, 0xed, 0xa0, 0x80, 0xc0, 0xaf, 0x62]);
    const repaired = sanitizeUTF8(decodeUtf8Lossy(bad));
    expect(isValidUtf8Bytes(new TextEncoder().encode(repaired))).toBe(true);
  });
});

describe('sanitizeUTF8 — lone surrogate stripping, pair preservation', () => {
  it('strips lone high and lone low surrogates without touching valid pairs', () => {
    expect(sanitizeUTF8('a\uD800b\uDC00c')).toBe('abc');
    expect(sanitizeUTF8('\uDC00lead')).toBe('lead');
    expect(sanitizeUTF8('trail\uDFFF')).toBe('trail');
    // Adjacent swapped pair: high followed by high then low → first high is lone, second+low form valid pair
    expect(sanitizeUTF8('\uD800😀')).toBe('😀');
    expect(sanitizeUTF8('😀')).toBe('😀');
  });

  it('normalizes CRLF/CR and strips control / noncharacter code points', () => {
    expect(sanitizeUTF8('a\r\nb\rc\nd\te')).toBe('a\nb\nc\nd\te');
    expect(sanitizeUTF8('a\x00b\x1Fc')).toBe('abc');
    expect(sanitizeUTF8('x￾￿y')).toBe('xy');
  });
});

describe('deepSanitizeParams — recursive parameter defense', () => {
  it('cleans strings inside nested arrays and plain objects', () => {
    const input = {
      q: 'term\uD800end',
      list: ['ok\uDC00', 'emoji😀ok', { deep: '\uD800deep\uD800' }],
      obj: { inner: { content: 'code\uDFFF' } },
      num: 42,
      bool: true,
      nil: null,
    };
    const out = deepSanitizeParams(input);
    expect(out).toEqual({
      q: 'termend',
      list: ['ok', 'emoji😀ok', { deep: 'deep' }],
      obj: { inner: { content: 'code' } },
      num: 42,
      bool: true,
      nil: null,
    });
  });

  it('passes Buffers, typed arrays and Dates through untouched and survives cycles', () => {
    const buf = Buffer.from([0xed, 0xa0, 0x80]);
    const d = new Date(12345);
    class Custom {
      s = '\uD800';
    }
    const c = new Custom();
    const input: Record<string, unknown> = { buf, arr: new Uint8Array([1, 2]), d, c, s: '\uD800x' };
    input.self = input;
    const out = deepSanitizeParams(input) as Record<string, unknown>;
    expect(out.buf).toBe(buf);
    expect(out.arr).toBe(input.arr);
    expect(out.d).toBe(d);
    expect(out.c).toBe(c);
    expect(out.s).toBe('x');
    expect(out.self).toBe(input);
  });
});

describe('isAutoRebuildableStoreError — rebuild vs environmental IO classification', () => {
  it('classifies invalid UTF-8, store damage, half-built 0_ tables and checksum WAL errors as rebuildable', () => {
    expect(
      isAutoRebuildableStoreError(
        new Error('Runtime exception: Failed calling LOWER: Invalid UTF-8.'),
      ),
    ).toBe(true);
    expect(
      isAutoRebuildableStoreError(
        new Error('Runtime exception: stored text in [name, content] is not valid UTF-8'),
      ),
    ).toBe(true);
    expect(
      isAutoRebuildableStoreError(
        new Error('graph store is damaged/corrupt: leftover half-built FTS'),
      ),
    ).toBe(true);
    expect(
      isAutoRebuildableStoreError(
        new Error('Binder exception: Table: 0_function_fts_appears_info already exists'),
      ),
    ).toBe(true);
    expect(
      isAutoRebuildableStoreError(new Error('WAL checksum verification failed at record 12')),
    ).toBe(true);
  });

  it('never auto-wipes on filesystem IO errors or .wal.checkpoint rename blockers', () => {
    expect(
      isAutoRebuildableStoreError(
        new Error(
          'Runtime exception: IO exception: Error renaming file /x/lbug.wal to /x/lbug.wal.checkpoint. ErrorMessage: Permission denied',
        ),
      ),
    ).toBe(false);
    expect(isAutoRebuildableStoreError(new Error('EACCES: permission denied, open'))).toBe(false);
    expect(isAutoRebuildableStoreError(new Error('ENOSPC: no space left on device'))).toBe(false);
    expect(isAutoRebuildableStoreError(new Error('some unrelated parser error'))).toBe(false);
  });
});
