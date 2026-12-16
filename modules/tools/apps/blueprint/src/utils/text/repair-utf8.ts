/** Windows-1252 characters for bytes 0x80-0x9F, which Latin-1 leaves as control codes. */
const CP1252_BYTE_BY_CHAR: ReadonlyMap<string, number> = new Map([
  ["\u20AC", 0x80],
  ["\u201A", 0x82],
  ["\u0192", 0x83],
  ["\u201E", 0x84],
  ["\u2026", 0x85],
  ["\u2020", 0x86],
  ["\u2021", 0x87],
  ["\u02C6", 0x88],
  ["\u2030", 0x89],
  ["\u0160", 0x8a],
  ["\u2039", 0x8b],
  ["\u0152", 0x8c],
  ["\u017D", 0x8e],
  ["\u2018", 0x91],
  ["\u2019", 0x92],
  ["\u201C", 0x93],
  ["\u201D", 0x94],
  ["\u2022", 0x95],
  ["\u2013", 0x96],
  ["\u2014", 0x97],
  ["\u02DC", 0x98],
  ["\u2122", 0x99],
  ["\u0161", 0x9a],
  ["\u203A", 0x9b],
  ["\u0153", 0x9c],
  ["\u017E", 0x9e],
  ["\u0178", 0x9f],
]);

/** The byte a character stands for when UTF-8 was read as Latin-1 or Windows-1252, else undefined. */
function misreadByte(char: string): number | undefined {
  const code = char.charCodeAt(0);
  if (code <= 0xff) return code;
  return CP1252_BYTE_BY_CHAR.get(char);
}

const isLeadByte = (byte: number | undefined) => byte !== undefined && byte >= 0xc2 && byte <= 0xf4;
const isContinuationByte = (byte: number | undefined) =>
  byte !== undefined && byte >= 0x80 && byte <= 0xbf;

/**
 * Repairs text whose UTF-8 bytes were decoded as Latin-1 or Windows-1252 upstream (`Â°F` -> `°F`,
 * `mÂ³/h` -> `m³/h`, `Ã…Â²` -> `Å²`). Text that does not look misdecoded, or whose bytes are not
 * valid UTF-8, comes back unchanged.
 */
export function repairMisdecodedUtf8(text: string): string {
  const chars = Array.from(text);
  const bytes = chars.map(misreadByte);
  if (bytes.some((byte) => byte === undefined)) return text;
  const looksMisread = bytes.some(
    (byte, i) => isLeadByte(byte) && isContinuationByte(bytes[i + 1])
  );
  if (!looksMisread) return text;
  try {
    return new TextDecoder("utf-8", { fatal: true }).decode(Uint8Array.from(bytes as number[]));
  } catch {
    return text;
  }
}
