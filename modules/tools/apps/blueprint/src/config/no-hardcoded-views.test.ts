import { readFileSync, readdirSync } from "node:fs";
import { join, relative } from "node:path";
import { describe, expect, it } from "vitest";

const SRC_ROOT = join(__dirname, "..");
const FORBIDDEN = /"(cdf_cdm|cdf_apps_shared|CogniteAsset)"/;

function walk(dir: string): string[] {
  const results: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = join(dir, entry.name);
    if (entry.isDirectory()) {
      if (
        entry.name === "__mocks__" ||
        entry.name === "__regression__" ||
        entry.name === "__compat__" ||
        entry.name === "test-utils" ||
        entry.name === "app-config"
      ) {
        continue;
      }
      results.push(...walk(full));
    } else if (
      (entry.name.endsWith(".ts") || entry.name.endsWith(".tsx")) &&
      !entry.name.endsWith(".test.ts") &&
      !entry.name.endsWith(".test.tsx")
    ) {
      results.push(full);
    }
  }
  return results;
}

describe("no hardcoded CDM or shared view literals in non-test source", () => {
  it("has zero forbidden literals outside app-config/", () => {
    const offenders: string[] = [];
    for (const file of walk(SRC_ROOT)) {
      const lines = readFileSync(file, "utf-8").split(/\r?\n/);
      lines.forEach((line, idx) => {
        if (FORBIDDEN.test(line)) {
          offenders.push(`${relative(SRC_ROOT, file)}:${idx + 1}: ${line.trim()}`);
        }
      });
    }
    expect(offenders).toEqual([]);
  });
});
