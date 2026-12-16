import { Readable } from "node:stream";
import { promisify } from "node:util";
import {
  constants as zlibConstants,
  createGunzip,
  createInflateRaw,
  inflate,
} from "node:zlib";

import { createStreamDecryptor, type StreamDecryptor } from "./pdf-decrypt.js";

const inflateBuffer = promisify(inflate);

/**
 * Content checks applied after ClamAV reports a file clean.
 *
 * ClamAV matches malware signatures. It does not flag two classes of hostile
 * but signature-free uploads that the VAPT retest exercised:
 *
 * - PDFs carrying active content (JavaScript, launch actions, form submission).
 * - Archive bombs. ClamAV caches identical nested members, so a recursive ZIP
 *   expanding to terabytes scans "OK" in milliseconds, then harms whoever
 *   extracts it (reviewers and automated review tooling).
 *
 * Both are reported as infected so they follow the existing quarantine path.
 */
export interface ContentPolicyLimits {
  /** Upper bound on bytes produced by decompressing every member at every depth. */
  maxExpandedBytes: number;
  /** Maximum archive nesting; the outer archive is depth 1. */
  maxArchiveDepth: number;
  /** Maximum archive members across every nesting level. */
  maxArchiveEntries: number;
  /** Largest nested archive or PDF member held in memory for inspection. */
  maxNestedBufferBytes: number;
  /** Members that expand beyond this many bytes must not exceed maxCompressionRatio. */
  ratioCheckMinBytes: number;
  /** Maximum expanded/compressed ratio for large members. */
  maxCompressionRatio: number;
  /** Largest PDF whose structure is inspected for active content. */
  maxPdfBytes: number;
}

export const DEFAULT_CONTENT_POLICY_LIMITS: ContentPolicyLimits = {
  maxExpandedBytes: 10 * 1024 ** 3,
  maxArchiveDepth: 6,
  maxArchiveEntries: 1_000_000,
  maxNestedBufferBytes: 256 * 1024 ** 2,
  ratioCheckMinBytes: 1024 ** 3,
  maxCompressionRatio: 1_000,
  maxPdfBytes: 128 * 1024 ** 2,
};

/** Outcome of content inspection; `reason` is safe to log. */
export type ContentVerdict =
  { blocked: false; note?: string } | { blocked: true; reason: string };

export type SniffedType = "zip" | "pdf" | "gzip";

/** Bytes needed to recognize every inspected format. */
export const SNIFF_BYTES = 1024;

const ZIP_LOCAL = 0x04034b50;
const ZIP_CENTRAL = 0x02014b50;
const ZIP_END = 0x06054b50;
const ZIP64_END = 0x06064b50;
const ZIP64_LOCATOR = 0x07064b50;

/**
 * Identifies formats with structural checks from their leading bytes.
 *
 * @param head - First bytes of a file (at least SNIFF_BYTES when available).
 * @returns The format to inspect, or undefined when no check applies.
 */
export function sniff(head: Buffer): SniffedType | undefined {
  if (head.length >= 4 && head[0] === 0x50 && head[1] === 0x4b) {
    const signature = head.readUInt32LE(0);
    if (
      signature === ZIP_LOCAL ||
      signature === ZIP_END ||
      signature === 0x08074b50
    ) {
      return "zip";
    }
  }
  if (head.length >= 3 && head[0] === 0x1f && head[1] === 0x8b && head[2] === 8)
    return "gzip";
  // PDF readers accept the header anywhere in the first kilobyte.
  if (head.subarray(0, SNIFF_BYTES).includes("%PDF-", 0, "latin1"))
    return "pdf";
  return undefined;
}

/** Thrown internally to stop inspection as soon as a file is blocked. */
class Blocked extends Error {}

/** Shared accounting across one top-level file and all of its members. */
interface InspectionState {
  limits: ContentPolicyLimits;
  expandedBytes: number;
  entries: number;
  notes: string[];
}

/**
 * Inspects a complete file already held in memory.
 *
 * @param content - Full file bytes.
 * @param limits - Policy thresholds.
 * @returns Whether the file must be treated as infected.
 */
export async function inspectContent(
  content: Buffer,
  limits: ContentPolicyLimits = DEFAULT_CONTENT_POLICY_LIMITS,
): Promise<ContentVerdict> {
  const state: InspectionState = {
    limits,
    expandedBytes: 0,
    entries: 0,
    notes: [],
  };
  try {
    await inspectMember(content, 0, state, "file");
  } catch (error) {
    if (error instanceof Blocked)
      return { blocked: true, reason: error.message };
    throw error;
  }
  return state.notes.length
    ? { blocked: false, note: state.notes.join("; ") }
    : { blocked: false };
}

/**
 * Dispatches one buffer to the check for its format.
 *
 * @param data - Member or file bytes.
 * @param depth - Archive levels enclosing this member.
 * @param state - Shared inspection accounting.
 * @param label - Path used in block reasons.
 */
async function inspectMember(
  data: Buffer,
  depth: number,
  state: InspectionState,
  label: string,
): Promise<void> {
  const type = sniff(data.subarray(0, SNIFF_BYTES));
  if (type === "zip") await inspectZip(data, depth + 1, state, label);
  else if (type === "gzip") await inspectGzip(data, depth + 1, state, label);
  else if (type === "pdf") await inspectPdf(data, state, label);
}

/**
 * Adds decompressed bytes and enforces the total expansion limit.
 *
 * @param state - Shared accounting.
 * @param bytes - Newly produced bytes.
 * @throws Blocked when the total exceeds maxExpandedBytes.
 */
function addExpanded(state: InspectionState, bytes: number): void {
  state.expandedBytes += bytes;
  if (state.expandedBytes > state.limits.maxExpandedBytes)
    throw new Blocked(
      `Archive expands beyond ${state.limits.maxExpandedBytes} bytes (decompression bomb)`,
    );
}

/**
 * Enforces the compression-ratio limit for one large member.
 *
 * @param state - Shared accounting with limits.
 * @param compressed - Stored size.
 * @param expanded - Decompressed size.
 * @param label - Member path for the reason.
 */
function checkRatio(
  state: InspectionState,
  compressed: number,
  expanded: number,
  label: string,
): void {
  const { ratioCheckMinBytes, maxCompressionRatio } = state.limits;
  if (
    expanded >= ratioCheckMinBytes &&
    expanded > Math.max(compressed, 1) * maxCompressionRatio
  )
    throw new Blocked(
      `${label} has a compression ratio above ${maxCompressionRatio}:1 (decompression bomb)`,
    );
}

/** Result of streaming decompression of one member. */
interface Expanded {
  bytes: number;
  /** Retained output when the member is itself an archive or PDF that fits in memory. */
  retained?: Buffer;
  corrupt: boolean;
}

/**
 * Decompresses one member while counting output, keeping only nested content
 * worth inspecting and stopping as soon as the expansion budget is exhausted.
 *
 * @param input - Compressed bytes.
 * @param kind - Raw DEFLATE (ZIP members) or gzip.
 * @param state - Shared accounting; its budget bounds the work done.
 * @returns Byte count and, for nested archives/PDFs, the expanded bytes.
 * @throws Blocked when the expansion budget is exceeded.
 */
function expand(
  input: Buffer,
  kind: "deflate" | "gzip",
  state: InspectionState,
): Promise<Expanded> {
  return new Promise((resolve, reject) => {
    const stream = kind === "gzip" ? createGunzip() : createInflateRaw();
    let bytes = 0;
    let head: Buffer[] | undefined = [];
    let headBytes = 0;
    let retained: Buffer[] | undefined;
    let done = false;
    const finish = (result: Expanded | Error) => {
      if (done) return;
      done = true;
      if (result instanceof Error) reject(result);
      else resolve(result);
    };
    stream.on("data", (chunk: Buffer) => {
      bytes += chunk.length;
      try {
        addExpanded(state, chunk.length);
      } catch (error) {
        stream.destroy();
        finish(error as Error);
        return;
      }
      if (head) {
        head.push(chunk);
        headBytes += chunk.length;
        if (headBytes >= SNIFF_BYTES) {
          const start = Buffer.concat(head);
          retained = sniff(start) ? [start] : undefined;
          head = undefined;
        }
      } else if (retained) {
        retained.push(chunk);
      }
      if (retained && bytes > state.limits.maxNestedBufferBytes) {
        retained = undefined;
        state.notes.push("nested member too large to inspect");
      }
    });
    stream.on("end", () => {
      if (head) {
        const start = Buffer.concat(head);
        retained = sniff(start) ? [start] : undefined;
      }
      finish({
        bytes,
        retained: retained && Buffer.concat(retained),
        corrupt: false,
      });
    });
    // Corrupt streams cannot be extracted either; count what was produced.
    stream.on("error", () => finish({ bytes, corrupt: true }));
    stream.end(input);
  });
}

/** One central-directory record with sizes resolved from ZIP64 extras. */
interface ZipEntry {
  name: string;
  flags: number;
  method: number;
  compressedSize: number;
  uncompressedSize: number;
  localOffset: number;
}

/**
 * Locates and parses the central directory, including ZIP64 records.
 *
 * @param data - Complete archive bytes.
 * @returns Entries plus the offset correction for prepended data, or undefined
 * when the archive has no readable central directory.
 */
function readCentralDirectory(
  data: Buffer,
  state: InspectionState,
): { entries: ZipEntry[]; shift: number } | undefined {
  const minimum = Math.max(0, data.length - 22 - 0xffff);
  let end = -1;
  for (let i = data.length - 22; i >= minimum; i -= 1) {
    if (data.readUInt32LE(i) === ZIP_END) {
      end = i;
      break;
    }
  }
  if (end < 0) return undefined;

  let total = data.readUInt16LE(end + 10);
  let size = data.readUInt32LE(end + 12);
  let offset = data.readUInt32LE(end + 16);
  let directoryEnd = end;
  if (total === 0xffff || size === 0xffffffff || offset === 0xffffffff) {
    const locator = end - 20;
    if (locator < 0 || data.readUInt32LE(locator) !== ZIP64_LOCATOR)
      return undefined;
    const record = Number(data.readBigUInt64LE(locator + 8));
    // The ZIP64 end record may also be shifted by prepended data; find it.
    const candidate =
      record + 56 <= data.length && data.readUInt32LE(record) === ZIP64_END
        ? record
        : data.lastIndexOf(Buffer.from([0x50, 0x4b, 0x06, 0x06]), locator);
    if (candidate < 0 || candidate + 56 > data.length) return undefined;
    total = Number(data.readBigUInt64LE(candidate + 32));
    size = Number(data.readBigUInt64LE(candidate + 40));
    offset = Number(data.readBigUInt64LE(candidate + 48));
    directoryEnd = candidate;
  }

  state.entries += total;
  if (state.entries > state.limits.maxArchiveEntries)
    throw new Blocked(
      `Archive contains more than ${state.limits.maxArchiveEntries} entries`,
    );

  // Self-extracting and concatenated archives store offsets relative to the
  // archive start; extractors correct them the same way.
  const start = directoryEnd - size;
  if (start < 0) return undefined;
  const shift = start - offset;

  const entries: ZipEntry[] = [];
  let cursor = start;
  for (let index = 0; index < total; index += 1) {
    if (cursor + 46 > data.length || data.readUInt32LE(cursor) !== ZIP_CENTRAL)
      return undefined;
    const nameLength = data.readUInt16LE(cursor + 28);
    const extraLength = data.readUInt16LE(cursor + 30);
    const commentLength = data.readUInt16LE(cursor + 32);
    const entry: ZipEntry = {
      flags: data.readUInt16LE(cursor + 8),
      method: data.readUInt16LE(cursor + 10),
      compressedSize: data.readUInt32LE(cursor + 20),
      uncompressedSize: data.readUInt32LE(cursor + 24),
      localOffset: data.readUInt32LE(cursor + 42),
      name: data.toString("utf8", cursor + 46, cursor + 46 + nameLength),
    };
    let extra = cursor + 46 + nameLength;
    const extraEnd = Math.min(extra + extraLength, data.length);
    while (extra + 4 <= extraEnd) {
      const id = data.readUInt16LE(extra);
      const length = data.readUInt16LE(extra + 2);
      if (id === 0x0001) {
        let field = extra + 4;
        const read = () => {
          const value =
            field + 8 <= extra + 4 + length
              ? Number(data.readBigUInt64LE(field))
              : undefined;
          field += 8;
          return value;
        };
        if (entry.uncompressedSize === 0xffffffff)
          entry.uncompressedSize = read() ?? entry.uncompressedSize;
        if (entry.compressedSize === 0xffffffff)
          entry.compressedSize = read() ?? entry.compressedSize;
        if (entry.localOffset === 0xffffffff)
          entry.localOffset = read() ?? entry.localOffset;
      }
      extra += 4 + length;
    }
    entries.push(entry);
    cursor += 46 + nameLength + extraLength + commentLength;
  }
  return { entries, shift };
}

/**
 * Checks a ZIP archive (including JAR/DOCX/XLSX) for bombs and hostile members.
 *
 * @param data - Complete archive bytes.
 * @param depth - Archive nesting level of this archive (outer = 1).
 * @param state - Shared accounting.
 * @param label - Archive path for reasons.
 */
async function inspectZip(
  data: Buffer,
  depth: number,
  state: InspectionState,
  label: string,
): Promise<void> {
  if (depth > state.limits.maxArchiveDepth)
    throw new Blocked(
      `${label} nests archives more than ${state.limits.maxArchiveDepth} levels deep (recursive archive bomb)`,
    );
  const directory = readCentralDirectory(data, state);
  if (!directory) {
    state.notes.push(`${label}: no readable ZIP central directory`);
    return;
  }

  // Locate member data. Members that share bytes are the overlapping-file
  // bomb construction; no legitimate archiver produces them.
  const located = directory.entries
    .filter((entry) => !entry.name.endsWith("/"))
    .map((entry) => {
      const local = entry.localOffset + directory.shift;
      if (
        local < 0 ||
        local + 30 > data.length ||
        data.readUInt32LE(local) !== ZIP_LOCAL
      )
        return { entry, local, start: -1, end: -1 };
      const start =
        local +
        30 +
        data.readUInt16LE(local + 26) +
        data.readUInt16LE(local + 28);
      return { entry, local, start, end: start + entry.compressedSize };
    })
    .sort((a, b) => a.local - b.local);
  for (let index = 1; index < located.length; index += 1) {
    const previous = located[index - 1]!;
    if (previous.start >= 0 && located[index]!.local < previous.end)
      throw new Blocked(
        `${label} contains overlapping entries (overlapping-file zip bomb)`,
      );
  }

  for (const { entry, start, end } of located) {
    const path = `${label}/${entry.name}`;
    const encrypted = (entry.flags & 1) === 1;
    const readable = start >= 0 && end <= data.length;
    if (encrypted || !readable || (entry.method !== 0 && entry.method !== 8)) {
      // Cannot decompress (encrypted, truncated, or an uncommon method):
      // account for the size the archive declares.
      addExpanded(state, entry.uncompressedSize);
      checkRatio(state, entry.compressedSize, entry.uncompressedSize, path);
      continue;
    }

    const stored = data.subarray(start, end);
    if (entry.method === 0) {
      addExpanded(state, stored.length);
      if (stored.length <= state.limits.maxNestedBufferBytes)
        await inspectMember(stored, depth, state, path);
      continue;
    }

    const expanded = await expand(stored, "deflate", state);
    checkRatio(state, stored.length, expanded.bytes, path);
    if (expanded.retained)
      await inspectMember(expanded.retained, depth, state, path);
  }
}

/**
 * Checks a gzip stream (including .tar.gz) for decompression bombs.
 *
 * @param data - Complete gzip bytes.
 * @param depth - Archive nesting level.
 * @param state - Shared accounting.
 * @param label - Path for reasons.
 */
async function inspectGzip(
  data: Buffer,
  depth: number,
  state: InspectionState,
  label: string,
): Promise<void> {
  if (depth > state.limits.maxArchiveDepth)
    throw new Blocked(
      `${label} nests archives more than ${state.limits.maxArchiveDepth} levels deep (recursive archive bomb)`,
    );
  const expanded = await expand(data, "gzip", state);
  checkRatio(state, data.length, expanded.bytes, label);
  if (expanded.retained)
    await inspectMember(
      expanded.retained,
      depth,
      state,
      `${label}/<gunzipped>`,
    );
}

/** PDF names that introduce executable or data-exfiltrating behaviour. */
const ACTIVE_PDF_NAMES = new Map([
  ["JavaScript", "JavaScript"],
  ["JS", "JavaScript"],
  ["Launch", "a Launch action"],
  ["RichMedia", "embedded rich media"],
  ["SubmitForm", "a SubmitForm action"],
  ["ImportData", "an ImportData action"],
  ["XFA", "an XFA form (which can run script)"],
]);

const PDF_NAME = /\/((?:[^\s()<>[\]{}/%#]|#[0-9A-Fa-f]{2})+)/g;

/**
 * Decodes `#xx` escapes in a PDF name, the usual way to hide `/JavaScript`.
 *
 * @param raw - Name text after the solidus.
 * @returns The decoded name.
 */
function decodeName(raw: string): string {
  return raw.replace(/#([0-9A-Fa-f]{2})/g, (_match, hex: string) =>
    String.fromCharCode(Number.parseInt(hex, 16)),
  );
}

/**
 * Rewrites every name in PDF syntax with its escapes decoded.
 *
 * @param text - PDF syntax.
 * @returns Equivalent text using plain names.
 */
function normalizeNames(text: string): string {
  return text.replace(PDF_NAME, (_match, raw: string) => `/${decodeName(raw)}`);
}

/**
 * Lists the decoded names that occur in PDF syntax text.
 *
 * @param text - PDF object text with stream data removed.
 * @returns Decoded names in order of appearance.
 */
function pdfNames(text: string): string[] {
  return Array.from(text.matchAll(PDF_NAME), (match) =>
    decodeName(match[1] ?? ""),
  );
}

/**
 * Removes literal strings and comments, whose text is data rather than PDF
 * syntax (for example a link to `https://example.com/wiki/JavaScript`).
 * Handles nested parentheses and backslash escapes.
 *
 * @param text - PDF syntax.
 * @returns Syntax with string and comment contents removed.
 */
function stripStringsAndComments(text: string): string {
  // Readers parse each object independently, so an unterminated string must
  // not hide later objects. Restart at every object boundary; a boundary inside
  // a genuine string only exposes more text to checking.
  return text
    .split(/(?=\bendobj\b|\b\d+\s+\d+\s+obj\b)/)
    .map(stripSegment)
    .join("");
}

/**
 * Removes strings and comments from one object's syntax.
 *
 * @param text - Syntax for at most one object.
 * @returns Syntax with string and comment contents removed.
 */
function stripSegment(text: string): string {
  const out: string[] = [];
  let segmentStart = 0;
  let index = 0;
  while (index < text.length) {
    const char = text.charCodeAt(index);
    if (char === 0x28 /* ( */) {
      out.push(text.slice(segmentStart, index), "()");
      let depth = 1;
      index += 1;
      while (index < text.length && depth > 0) {
        const inner = text.charCodeAt(index);
        if (inner === 0x5c /* \ */) index += 2;
        else {
          if (inner === 0x28) depth += 1;
          else if (inner === 0x29) depth -= 1;
          index += 1;
        }
      }
      segmentStart = index;
    } else if (char === 0x25 /* % */) {
      out.push(text.slice(segmentStart, index), " ");
      while (
        index < text.length &&
        text.charCodeAt(index) !== 0x0a &&
        text.charCodeAt(index) !== 0x0d
      )
        index += 1;
      segmentStart = index;
    } else {
      index += 1;
    }
  }
  out.push(text.slice(segmentStart));
  return out.join("");
}

/**
 * Fails when PDF syntax names an active-content feature.
 *
 * @param text - Object text (outside stream data, or object-stream contents).
 * @param label - File path for the reason.
 */
function rejectActiveNames(text: string, label: string): void {
  for (const name of pdfNames(stripStringsAndComments(text))) {
    const feature = ACTIVE_PDF_NAMES.get(name);
    if (feature) throw new Blocked(`${label} is a PDF containing ${feature}`);
  }
}

/**
 * Checks a PDF for active content.
 *
 * Action dictionaries live either in top-level objects or inside compressed
 * object streams (`/Type /ObjStm`), so both are read. Other stream data
 * (images, fonts, page content) cannot hold actions and is skipped, which also
 * avoids false matches in binary data. Object streams that cannot be decoded
 * are rejected rather than trusted.
 *
 * @param data - Complete PDF bytes.
 * @param state - Shared accounting.
 * @param label - File path for reasons.
 */
async function inspectPdf(
  data: Buffer,
  state: InspectionState,
  label: string,
): Promise<void> {
  if (data.length > state.limits.maxPdfBytes) {
    state.notes.push(`${label}: PDF too large for active-content inspection`);
    return;
  }
  const text = data.toString("latin1");
  const streamStart = />>\s*stream(?:\r\n|\n|\r)/g;
  const outside: string[] = [];
  const objectStreams: {
    dictionary: string;
    body: Buffer;
    objectNumber: number;
    generation: number;
  }[] = [];
  let cursor = 0;
  for (const match of text.matchAll(streamStart)) {
    if (match.index < cursor) continue;
    const dataStart = match.index + match[0].length;
    const endIndex = text.indexOf("endstream", dataStart);
    const dataEnd = endIndex < 0 ? text.length : endIndex;
    const objectStart = Math.max(
      text.lastIndexOf("obj", match.index),
      cursor,
      match.index - 8192,
    );
    const dictionary = text.slice(objectStart, match.index + 2);
    outside.push(text.slice(cursor, match.index + 2));
    const names = pdfNames(dictionary);
    const typeIndex = names.indexOf("Type");
    if (typeIndex >= 0 && names[typeIndex + 1] === "ObjStm") {
      const header = /(\d+)\s+(\d+)\s*$/.exec(
        text.slice(Math.max(0, objectStart - 24), objectStart),
      );
      // Prefer the declared length: encrypted data must not include the EOL
      // that precedes `endstream`.
      const declared = /\/Length\s+(\d+)(?!\s+\d+\s+R)/.exec(dictionary);
      const length = declared ? Number(declared[1]) : undefined;
      objectStreams.push({
        dictionary,
        body: data.subarray(
          dataStart,
          length !== undefined && dataStart + length <= dataEnd
            ? dataStart + length
            : dataEnd,
        ),
        objectNumber: Number(header?.[1] ?? 0),
        generation: Number(header?.[2] ?? 0),
      });
    }
    cursor = endIndex < 0 ? text.length : endIndex + "endstream".length;
  }
  outside.push(text.slice(cursor));
  const objectText = outside.join("\n");
  rejectActiveNames(objectText, label);

  let decrypt: StreamDecryptor | undefined;
  if (
    objectStreams.length &&
    pdfNames(stripStringsAndComments(objectText)).includes("Encrypt")
  ) {
    decrypt = streamDecryptor(text, normalizeNames(objectText));
    if (!decrypt)
      throw new Blocked(
        `${label} is an encrypted PDF with compressed object streams that cannot be inspected`,
      );
  }

  let decodedBytes = 0;
  for (const objectStream of objectStreams) {
    const dictionary = normalizeNames(objectStream.dictionary);
    const filterValue = /\/Filter\s*(\[[^\]]*\]|\/[^\s/[\]<>()]+)/.exec(
      dictionary,
    );
    const filters = filterValue ? pdfNames(filterValue[1] ?? "") : [];
    const onlyFlate =
      filters.length === 1 &&
      (filters[0] === "FlateDecode" || filters[0] === "Fl");
    if (filters.length && !onlyFlate)
      throw new Blocked(
        `${label} uses an object-stream encoding that cannot be inspected`,
      );
    if (/\/Predictor\s+0*([2-9]|\d{2,})/.test(dictionary))
      throw new Blocked(
        `${label} uses a predictor on an object stream that cannot be inspected`,
      );
    let body = objectStream.body;
    if (decrypt) {
      try {
        body = decrypt(
          body,
          objectStream.objectNumber,
          objectStream.generation,
        );
      } catch {
        throw new Blocked(
          `${label} contains an encrypted object stream that cannot be decoded`,
        );
      }
    }
    if (onlyFlate) {
      const remaining = state.limits.maxNestedBufferBytes - decodedBytes;
      try {
        body = await inflateBuffer(body, {
          finishFlush: zlibConstants.Z_SYNC_FLUSH,
          maxOutputLength: Math.max(remaining, 1),
        });
      } catch {
        throw new Blocked(
          `${label} contains an object stream that cannot be decoded`,
        );
      }
      decodedBytes += body.length;
      addExpanded(state, body.length);
    }
    rejectActiveNames(body.toString("latin1"), label);
  }
}

/**
 * Locates the /Encrypt dictionary (direct, or by reference from a trailer or
 * cross-reference stream) and builds an empty-password stream decryptor.
 *
 * @param text - Whole PDF as Latin-1 text.
 * @param objectText - Normalized syntax outside stream data.
 * @returns A decryptor, or undefined when the document cannot be decrypted.
 */
function streamDecryptor(
  text: string,
  objectText: string,
): StreamDecryptor | undefined {
  let encrypt: string | undefined;
  const direct = /\/Encrypt\s*<</.exec(objectText);
  const reference = /\/Encrypt\s+(\d+)\s+(\d+)\s+R/.exec(objectText);
  if (reference) {
    const header = new RegExp(
      `(?:^|[^0-9])${reference[1]}\\s+${reference[2]}\\s+obj\\b`,
    ).exec(text);
    if (header) {
      const end = text.indexOf("endobj", header.index);
      encrypt = normalizeNames(
        text.slice(header.index, end < 0 ? undefined : end),
      );
    }
  } else if (direct) {
    encrypt = objectText.slice(direct.index, direct.index + 4096);
  }
  return encrypt ? createStreamDecryptor(encrypt, objectText) : undefined;
}

/** Retained copy of a stream, collected while ClamAV consumes it. */
export interface StreamCapture {
  /** Stream to hand to ClamAV in place of the original. */
  stream: Readable;
  /** Format sniffed from the first bytes, once known. */
  type(): SniffedType | undefined;
  /** Full content, available only when sniffed and completely read. */
  content(): Buffer | undefined;
}

/**
 * Wraps a source stream so its bytes are kept while being scanned, but only
 * when the leading bytes identify an inspected format. Memory is bounded by the
 * scanner's own file-size limit, which is enforced before scanning.
 *
 * @param source - S3 object stream.
 * @returns Capture handle exposing the wrapped stream and retained content.
 */
export function captureStream(source: Readable): StreamCapture {
  let head: Buffer[] = [];
  let headBytes = 0;
  let decided = false;
  let sniffed: SniffedType | undefined;
  let chunks: Buffer[] | undefined;
  let complete = false;

  const decide = () => {
    const start = Buffer.concat(head);
    sniffed = sniff(start);
    chunks = sniffed ? [start] : undefined;
    head = [];
    decided = true;
  };

  async function* forward(): AsyncGenerator<Buffer> {
    try {
      for await (const value of source) {
        const chunk = Buffer.isBuffer(value)
          ? value
          : Buffer.from(value as Uint8Array);
        if (!decided) {
          head.push(chunk);
          headBytes += chunk.length;
          if (headBytes >= SNIFF_BYTES) decide();
        } else if (chunks) {
          chunks.push(chunk);
        }
        yield chunk;
      }
      if (!decided) decide();
      complete = true;
    } finally {
      if (!source.destroyed) source.destroy();
    }
  }

  return {
    stream: Readable.from(forward(), { objectMode: false }),
    type: () => sniffed,
    content: () => (complete && chunks ? Buffer.concat(chunks) : undefined),
  };
}
