import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

const SRC = join(__dirname, "..");

function sourceFiles(dir: string): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) out.push(...sourceFiles(path));
    else if (/\.(ts|tsx)$/.test(entry.name) && !/\.test\./.test(entry.name)) out.push(path);
  }
  return out;
}

describe("reason constants", () => {
  it("every exported *_REASON is at most 40 characters", () => {
    const found: Array<{ name: string; text: string }> = [];
    for (const file of sourceFiles(SRC)) {
      const text = readFileSync(file, "utf8");
      for (const m of text.matchAll(/export const ([A-Z_]*_REASON)\s*=\s*\n?\s*"([^"]*)"/g)) {
        found.push({ name: `${m[1]} (${file.replace(SRC, "src")})`, text: m[2] });
      }
    }
    expect(found.length).toBeGreaterThan(10);
    const tooLong = found.filter((f) => f.text.length > 40).map((f) => `${f.name}: ${f.text}`);
    expect(tooLong).toEqual([]);
  });
});
