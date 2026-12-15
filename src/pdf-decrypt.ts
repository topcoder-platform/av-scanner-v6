import { createCipheriv, createDecipheriv, createHash } from "node:crypto";

/**
 * Decrypts PDF streams protected by the standard security handler with an
 * empty user password, which is how readers open "permission-protected" PDFs
 * without prompting. Only what the content policy needs is implemented:
 * deriving the file key and decrypting stream data. Documents that need a real
 * user password cannot be opened without it and are left undecryptable.
 */

/** Decrypts the raw data of one stream object. */
export type StreamDecryptor = (
  data: Buffer,
  objectNumber: number,
  generation: number,
) => Buffer;

const PASSWORD_PADDING = Buffer.from(
  "28bf4e5e4e758a4164004e56fffa01082e2e00b6d0683e802f0ca9fe6453697a",
  "hex",
);

/**
 * Parses a PDF literal string body (text after the opening parenthesis).
 *
 * @param text - Latin-1 PDF text.
 * @param start - Index just after `(`.
 * @returns String bytes.
 */
function literalString(text: string, start: number): Buffer {
  const bytes: number[] = [];
  let depth = 1;
  for (let index = start; index < text.length; index += 1) {
    const char = text[index]!;
    if (char === "\\") {
      const next = text[index + 1] ?? "";
      const escapes: Record<string, number> = {
        n: 10,
        r: 13,
        t: 9,
        b: 8,
        f: 12,
        "(": 40,
        ")": 41,
        "\\": 92,
      };
      if (next in escapes) {
        bytes.push(escapes[next]!);
        index += 1;
      } else if (/[0-7]/.test(next)) {
        const octal = /^[0-7]{1,3}/.exec(text.slice(index + 1, index + 4))![0];
        bytes.push(Number.parseInt(octal, 8) & 0xff);
        index += octal.length;
      } else if (next === "\r" || next === "\n") {
        index += next === "\r" && text[index + 2] === "\n" ? 2 : 1;
      } else {
        index += 1;
        bytes.push(next.charCodeAt(0));
      }
      continue;
    }
    if (char === "(") depth += 1;
    if (char === ")") {
      depth -= 1;
      if (depth === 0) break;
    }
    bytes.push(char.charCodeAt(0) & 0xff);
  }
  return Buffer.from(bytes);
}

/**
 * Reads the string value of a dictionary key, literal or hexadecimal.
 *
 * @param dictionary - Dictionary text.
 * @param key - Key name without the solidus.
 * @returns String bytes, or undefined when absent.
 */
function stringValue(dictionary: string, key: string): Buffer | undefined {
  const match = new RegExp(`/${key}\\s*([(<])`).exec(dictionary);
  if (!match) return undefined;
  const start = match.index + match[0].length;
  if (match[1] === "(") return literalString(dictionary, start);
  const end = dictionary.indexOf(">", start);
  if (end < 0) return undefined;
  let hex = dictionary.slice(start, end).replace(/[^0-9A-Fa-f]/g, "");
  if (hex.length % 2) hex += "0";
  return Buffer.from(hex, "hex");
}

/**
 * Reads an integer dictionary value.
 *
 * @param dictionary - Dictionary text.
 * @param key - Key name without the solidus.
 * @returns The integer, or undefined when absent.
 */
function integerValue(dictionary: string, key: string): number | undefined {
  const match = new RegExp(`/${key}\\s+(-?\\d+)(?!\\s+\\d+\\s+R)`).exec(
    dictionary,
  );
  return match ? Number(match[1]) : undefined;
}

/**
 * RC4 stream cipher (no longer offered by OpenSSL 3's default provider).
 *
 * @param key - Cipher key.
 * @param data - Input bytes.
 * @returns Output bytes.
 */
function rc4(key: Buffer, data: Buffer): Buffer {
  const state = Array.from({ length: 256 }, (_value, index) => index);
  let j = 0;
  for (let i = 0; i < 256; i += 1) {
    j = (j + state[i]! + key[i % key.length]!) & 0xff;
    [state[i], state[j]] = [state[j]!, state[i]!];
  }
  const output = Buffer.alloc(data.length);
  let i = 0;
  j = 0;
  for (let index = 0; index < data.length; index += 1) {
    i = (i + 1) & 0xff;
    j = (j + state[i]!) & 0xff;
    [state[i], state[j]] = [state[j]!, state[i]!];
    output[index] = data[index]! ^ state[(state[i]! + state[j]!) & 0xff]!;
  }
  return output;
}

/**
 * Decrypts AES-CBC data whose first 16 bytes are the IV.
 *
 * @param key - 16- or 32-byte key.
 * @param data - IV followed by ciphertext.
 * @returns Plaintext with PKCS#7 padding removed when valid.
 */
function aesDecrypt(key: Buffer, data: Buffer): Buffer {
  if (data.length < 32) return Buffer.alloc(0);
  const iv = data.subarray(0, 16);
  const body = data.subarray(16, 16 + Math.floor((data.length - 16) / 16) * 16);
  const decipher = createDecipheriv(
    key.length === 32 ? "aes-256-cbc" : "aes-128-cbc",
    key,
    iv,
  );
  decipher.setAutoPadding(false);
  const plain = Buffer.concat([decipher.update(body), decipher.final()]);
  const pad = plain[plain.length - 1] ?? 0;
  return pad >= 1 && pad <= 16 ? plain.subarray(0, plain.length - pad) : plain;
}

/**
 * ISO 32000-2 algorithm 2.B (revision 6 password hash).
 *
 * @param password - Password bytes.
 * @param salt - Eight-byte salt.
 * @param userData - Extra input (empty for the user password).
 * @returns 32-byte hash.
 */
function revision6Hash(
  password: Buffer,
  salt: Buffer,
  userData: Buffer,
): Buffer {
  let k = createHash("sha256")
    .update(Buffer.concat([password, salt, userData]))
    .digest();
  for (let round = 0; ; round += 1) {
    const k1 = Buffer.concat(
      Array.from({ length: 64 }, () => Buffer.concat([password, k, userData])),
    );
    const cipher = createCipheriv(
      "aes-128-cbc",
      k.subarray(0, 16),
      k.subarray(16, 32),
    );
    cipher.setAutoPadding(false);
    const e = Buffer.concat([cipher.update(k1), cipher.final()]);
    let sum = 0;
    for (let index = 0; index < 16; index += 1) sum += e[index]!;
    k = createHash(["sha256", "sha384", "sha512"][sum % 3]!)
      .update(e)
      .digest();
    if (round >= 63 && e[e.length - 1]! <= round - 31) break;
  }
  return k.subarray(0, 32);
}

/**
 * Builds a stream decryptor for an encrypted PDF, using the empty user password.
 *
 * @param encrypt - Text of the /Encrypt dictionary.
 * @param trailer - Text containing the trailer /ID entry.
 * @returns A decryptor, or undefined when the handler or password is unsupported.
 */
export function createStreamDecryptor(
  encrypt: string,
  trailer: string,
): StreamDecryptor | undefined {
  if (!/\/Filter\s*\/Standard\b/.test(encrypt)) return undefined;
  const version = integerValue(encrypt, "V") ?? 0;
  const revision = integerValue(encrypt, "R") ?? 2;
  const method = /\/CFM\s*\/(\w+)/.exec(encrypt)?.[1];
  const streamFilter = /\/StmF\s*\/(\w+)/.exec(encrypt)?.[1];
  if (version >= 4 && streamFilter === "Identity") return (data) => data;

  if (revision >= 5) {
    const user = stringValue(encrypt, "U");
    const userKey = stringValue(encrypt, "UE");
    if (!user || user.length < 48 || !userKey || userKey.length < 32)
      return undefined;
    const keySalt = user.subarray(40, 48);
    const intermediate =
      revision === 5
        ? createHash("sha256").update(keySalt).digest()
        : revision6Hash(Buffer.alloc(0), keySalt, Buffer.alloc(0));
    const decipher = createDecipheriv(
      "aes-256-cbc",
      intermediate,
      Buffer.alloc(16),
    );
    decipher.setAutoPadding(false);
    const fileKey = Buffer.concat([
      decipher.update(userKey.subarray(0, 32)),
      decipher.final(),
    ]);
    return (data) => aesDecrypt(fileKey, data);
  }

  const owner = stringValue(encrypt, "O");
  const permissions = integerValue(encrypt, "P");
  const id = /\/ID\s*\[\s*(<[^>]*>|\((?:\\.|[^\\)])*\))/.exec(trailer);
  if (!owner || permissions === undefined || !id) return undefined;
  const firstId = stringValue(`/ID ${id[1]}`, "ID") ?? Buffer.alloc(0);
  // V4 keys are always 128-bit; its /Length entries belong to crypt filters
  // (in bytes). Earlier versions declare the key length in bits.
  const length =
    revision === 2
      ? 5
      : version >= 4
        ? 16
        : Math.min(
            16,
            Math.max(5, (integerValue(encrypt, "Length") ?? 40) / 8),
          );
  const permissionBytes = Buffer.alloc(4);
  permissionBytes.writeInt32LE(permissions);
  const hash = createHash("md5").update(
    Buffer.concat([
      PASSWORD_PADDING,
      owner.subarray(0, 32),
      permissionBytes,
      firstId,
    ]),
  );
  if (revision >= 4 && /\/EncryptMetadata\s+false/.test(encrypt))
    hash.update(Buffer.from([0xff, 0xff, 0xff, 0xff]));
  let key = hash.digest().subarray(0, length);
  if (revision >= 3) {
    for (let round = 0; round < 50; round += 1)
      key = createHash("md5").update(key).digest().subarray(0, length);
  }
  const aes = version >= 4 && method === "AESV2";
  return (data, objectNumber, generation) => {
    const objectBytes = Buffer.from([
      objectNumber & 0xff,
      (objectNumber >> 8) & 0xff,
      (objectNumber >> 16) & 0xff,
      generation & 0xff,
      (generation >> 8) & 0xff,
    ]);
    const objectKey = createHash("md5")
      .update(
        Buffer.concat([
          key,
          objectBytes,
          aes ? Buffer.from("sAlT") : Buffer.alloc(0),
        ]),
      )
      .digest()
      .subarray(0, Math.min(length + 5, 16));
    return aes ? aesDecrypt(objectKey, data) : rc4(objectKey, data);
  };
}
