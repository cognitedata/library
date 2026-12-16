/**
 * REGRESSION: saving a report failed with 403 on the `cdf_cdm:CogniteFile` container.
 *
 * The report upsert wrote `uploadedTime` (set by CDF only), after a classic upload that left an
 * orphaned file. Every CogniteFile node is now written through `upsertCogniteFileNode`, which
 * sends only writable properties, and its content through `uploadCogniteFileContent`.
 *
 * LOCK: no source file writes isUploaded / uploadedTime / path / root / pathLastUpdatedTime to a
 * `cdf_cdm` source, and nothing but src/utils/cdf/cognite-file-node.ts writes a CogniteFile source
 * or asks for a file upload link.
 */

import { readFileSync, readdirSync, statSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const SRC = join(dirname(fileURLToPath(import.meta.url)), "..");
const HELPER = "utils/cdf/cognite-file-node.ts";
const SYSTEM_MANAGED = /\b(isUploaded|uploadedTime|path|root|pathLastUpdatedTime)\s*[:,}]/;
const CDM_SOURCE = /cdf_cdm|CDM_SPACE|CogniteFile|COGNITE_FILE/;
const COGNITE_FILE_SOURCE = /CogniteFile|COGNITE_FILE/;

function sourceFiles(dir: string): string[] {
  const out: string[] = [];
  for (const name of readdirSync(dir)) {
    const path = join(dir, name);
    if (statSync(path).isDirectory()) {
      if (name === "__regression__" || name === "__compat__" || name === "test-utils") continue;
      out.push(...sourceFiles(path));
    } else if (
      /\.tsx?$/.test(name) &&
      !/\.(test|spec)\.tsx?$/.test(name) &&
      !name.endsWith(".d.ts")
    ) {
      out.push(path);
    }
  }
  return out;
}

function stripComments(code: string): string {
  return code.replace(/\/\*[\s\S]*?\*\//g, "").replace(/^\s*\/\/.*$/gm, "");
}

/** Index of the brace matching the one at `open`. */
function matchingBrace(code: string, open: number): number {
  let depth = 0;
  for (let i = open; i < code.length; i++) {
    if (code[i] === "{") depth++;
    else if (code[i] === "}" && --depth === 0) return i;
  }
  return code.length - 1;
}

/** Index of the unmatched `{` that encloses `at`. */
function enclosingBrace(code: string, at: number): number {
  let depth = 0;
  for (let i = at - 1; i >= 0; i--) {
    if (code[i] === "}") depth++;
    else if (code[i] === "{" && depth-- === 0) return i;
  }
  return -1;
}

/** Text with nested objects removed, so only top-level keys remain. */
function topLevel(objectText: string): string {
  let depth = 0;
  let out = "";
  for (const ch of objectText) {
    if (ch === "{") depth++;
    if (depth <= 1) out += ch;
    if (ch === "}") depth--;
  }
  return out;
}

/** Text of `const <name> = {...}` in the same file, so `source: fileView` can be resolved. */
function localObject(code: string, name: string): string {
  const declaration = new RegExp(`(?:const|let)\\s+${name}\\b[^=]*=\\s*\\{`).exec(code);
  if (!declaration) return "";
  const open = declaration.index + declaration[0].length - 1;
  return code.slice(open, matchingBrace(code, open) + 1);
}

/** Problems in one file's DMS write sources (`{ source, properties }` entries). */
function cogniteFileWriteProblems(code: string, isHelper: boolean): string[] {
  const text = stripComments(code);
  const problems: string[] = [];
  if (!isHelper && text.includes("files/uploadlink")) {
    problems.push("asks for a file upload link outside the helper");
  }
  for (const match of text.matchAll(/\bproperties\s*:\s*\{/g)) {
    const propsOpen = (match.index ?? 0) + match[0].length - 1;
    const propsClose = matchingBrace(text, propsOpen);
    const entryOpen = enclosingBrace(text, match.index ?? 0);
    if (entryOpen < 0) continue;
    const entryClose = matchingBrace(text, entryOpen);
    const rest = text.slice(entryOpen, match.index) + text.slice(propsClose + 1, entryClose + 1);
    const sourceKey = /\bsource\s*:\s*([A-Za-z_$][\w$]*)?/.exec(topLevel(rest));
    if (!sourceKey) continue;
    const sourceText = rest + (sourceKey[1] ? localObject(text, sourceKey[1]) : "");
    if (!CDM_SOURCE.test(sourceText)) continue;
    const properties = topLevel(text.slice(propsOpen, propsClose + 1));
    const key = SYSTEM_MANAGED.exec(properties);
    if (key) problems.push(`writes system-managed ${key[1]} to a cdf_cdm source`);
    if (!isHelper && COGNITE_FILE_SOURCE.test(sourceText)) {
      problems.push("writes a CogniteFile source outside the helper");
    }
  }
  return problems;
}

describe("CogniteFile writes", () => {
  it("flags the report write that was refused with 403", () => {
    const oldReportSave = `
      const COGNITE_FILE_VIEW = { space: "cdf_cdm", externalId: "CogniteFile", version: "v1" } as const;
      await client.instances.upsert({ items: [{ instanceType: "node", sources: [
        {
          source: { type: "view", space: COGNITE_FILE_VIEW.space, externalId: COGNITE_FILE_VIEW.externalId },
          properties: { name: report.name, mimeType: "text/markdown", uploadedTime: new Date().toISOString() },
        },
      ] }] });`;
    expect(cogniteFileWriteProblems(oldReportSave, false)).toEqual([
      "writes system-managed uploadedTime to a cdf_cdm source",
      "writes a CogniteFile source outside the helper",
    ]);
  });

  it("flags system-managed keys even in the helper, and resolves a local source constant", () => {
    const helperLike = `
      const fileView = { type: "view", space: "cdf_cdm", externalId: "CogniteFile", version: "v1" };
      upsert({ items: [{ sources: [{ source: fileView, properties: { name, isUploaded: true } }] }] });`;
    expect(cogniteFileWriteProblems(helperLike, true)).toEqual([
      "writes system-managed isUploaded to a cdf_cdm source",
    ]);
    expect(cogniteFileWriteProblems(helperLike, false)).toContain(
      "writes a CogniteFile source outside the helper"
    );
  });

  it("ignores reads and other views", () => {
    const fine = `
      client.instances.list({ sources: [{ source: COGNITE_FILE_VIEW }] });
      upsert({ sources: [{ source: BACKGROUND_FILE_VIEW, properties: { viewExternalId: "CogniteFile", path: "x" } }] });`;
    expect(cogniteFileWriteProblems(fine, false)).toEqual([]);
  });

  it("no source file writes CogniteFile outside the helper or writes system-managed properties", () => {
    const problems = sourceFiles(SRC).flatMap((path) => {
      const file = relative(SRC, path);
      return cogniteFileWriteProblems(readFileSync(path, "utf8"), file === HELPER).map(
        (problem) => `${file}: ${problem}`
      );
    });
    expect(problems).toEqual([]);
  });
});
