/**
 * Strict UTF-8 validation and sanitization helpers (pure, dependency-free).
 *
 * LadybugDB stores VARCHAR values as raw bytes without validating UTF-8 on
 * every code path. Two distinct hazards must be defended against:
 *
 *  1. JS strings containing lone UTF-16 surrogates (`\uD800`-`\uDFFF`).
 *     - Cypher string-literal `\uXXXX` escapes are parsed by LadybugDB into
 *       WTF-8 bytes (`ED A0 80`), which are INVALID UTF-8 on disk.
 *     - Prepared-statement parameter binding converts JS strings via N-API,
 *       which replaces lone surrogates with U+FFFD — but only for top-level
 *       strings the binding handles, never rely on driver internals.
 *  2. Raw bytes already persisted in a store damaged by interrupted runs,
 *     unsafe WAL sidecar quarantine, or concurrent writers. Reading them back
 *     as a JS string decodes U+FFFD and hides the damage, so validation MUST
 *     inspect raw `encode(col)` bytes with a fatal UTF-8 decoder.
 */

const STRICT_UTF8_DECODER = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
const LENIENT_UTF8_DECODER = new TextDecoder('utf-8', { fatal: false, ignoreBOM: true });

/**
 * Returns true iff `bytes` is a well-formed RFC 3629 UTF-8 byte sequence.
 * Rejects WTF-8 surrogates (ED A0..BF ..), overlong encodings (C0/C1, E0 80..,
 * F0 80..), code points above U+10FFFF (F4 90.., F5..FF), stray continuation
 * bytes and truncated sequences.
 */
export const isValidUtf8Bytes = (bytes: Uint8Array): boolean => {
  try {
    STRICT_UTF8_DECODER.decode(bytes);
    return true;
  } catch {
    return false;
  }
};

/** Lossy decode used ONLY to rewrite an offending row into valid UTF-8. */
export const decodeUtf8Lossy = (bytes: Uint8Array): string => LENIENT_UTF8_DECODER.decode(bytes);

/**
 * Clean a JS string before embedding it in Cypher text or CSV:
 * - normalizes CRLF / lone CR to LF (preserves LF and tab, strips other C0/C1
 *   control characters that break CSV rows)
 * - strips LONE surrogates (high surrogates not followed by a low surrogate,
 *   and low surrogates not preceded by a high surrogate) while PRESERVING
 *   valid surrogate pairs such as emoji (😀, 🎉) intact
 * - strips U+FFFE / U+FFFF noncharacters
 */
export const sanitizeUTF8 = (str: string): string => {
  return str
    .replace(/\r\n/g, '\n')
    .replace(/\r/g, '\n')
    .replace(/[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]/g, '')
    .replace(/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/g, '')
    .replace(/[\uFFFE\uFFFF]/g, '');
};

/**
 * Recursively sanitize string values in Cypher query parameters.
 * Handles nested arrays and plain objects (e.g. keyword lists, property maps);
 * leaves Buffers, typed arrays, Dates and class instances untouched.
 */
export const deepSanitizeParams = <T>(value: T, seen: WeakSet<object> = new WeakSet()): T => {
  if (typeof value === 'string') {
    return sanitizeUTF8(value) as unknown as T;
  }
  if (value === null || typeof value !== 'object') {
    return value;
  }
  if (value instanceof Uint8Array || value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
    return value;
  }
  if (value instanceof Date) {
    return value;
  }
  if (seen.has(value as object)) {
    return value;
  }
  seen.add(value as object);
  if (Array.isArray(value)) {
    return value.map((item) => deepSanitizeParams(item, seen)) as unknown as T;
  }
  const proto = Object.getPrototypeOf(value);
  if (proto === Object.prototype || proto === null) {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      out[k] = deepSanitizeParams(v, seen);
    }
    return out as unknown as T;
  }
  return value;
};
