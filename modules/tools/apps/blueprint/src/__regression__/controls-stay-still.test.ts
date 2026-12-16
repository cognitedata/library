/**
 * REGRESSION: buttons grew while busy ("Import" became "Importing… ⟳") and disabled controls
 * showed the "not allowed" cursor with a slow native tooltip.
 *
 * A busy button now passes `loading` (plus `busyLabel` for screen readers) and keeps its label:
 * the Button shim (cogs-compat/legacy-button.tsx) hides the content in place and draws a spinner
 * over it, so the width never changes. Disabled controls use the normal arrow (style.css) and give
 * their reason in a quick tooltip, never a native `title`.
 *
 * LOCK: no source swaps a button's label for a busy one, swaps in a Loader icon, sets a Modal's
 * `okText` from a condition, sets the `not-allowed` cursor outside the canvas engine (which uses
 * it for drag feedback on the stage), or explains a menu row with a native `title` (rows pass
 * `disabledReason`, shown in the quick tooltip).
 */

import { readFileSync, readdirSync, statSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const SRC = join(dirname(fileURLToPath(import.meta.url)), "..");

function sourceFiles(dir: string): string[] {
  const out: string[] = [];
  for (const name of readdirSync(dir)) {
    const path = join(dir, name);
    if (statSync(path).isDirectory()) {
      if (name === "__regression__" || name === "__compat__" || name === "test-utils") continue;
      out.push(...sourceFiles(path));
    } else if (/\.(tsx?|css)$/.test(name) && !/\.(test|spec)\.tsx?$/.test(name)) {
      out.push(path);
    }
  }
  return out;
}

const files = sourceFiles(SRC).map((path) => ({
  path: relative(SRC, path),
  code: readFileSync(path, "utf8"),
}));

/** Index just past the `>` that ends the opening tag at `start` (skips `{…}` and quoted text). */
function openingTagEnd(code: string, start: number): number {
  let depth = 0;
  let quote: string | null = null;
  for (let i = start; i < code.length; i++) {
    const ch = code[i];
    if (quote) {
      if (ch === quote) quote = null;
    } else if (ch === '"' || ch === "'" || ch === "`") {
      if (depth > 0 || ch === '"') quote = ch;
    } else if (ch === "{") depth++;
    else if (ch === "}") depth--;
    else if (ch === ">" && depth === 0) return i + 1;
  }
  return code.length;
}

/** Every `<Tag …/>` or `<Tag …>…</Tag>` element in a file (Tag may be dotted: Menu.Item). */
function elementsOf(code: string, tag: string): string[] {
  const out: string[] = [];
  const open = new RegExp(`<${tag.replace(".", "\\.")}\\b`, "g");
  for (let match = open.exec(code); match; match = open.exec(code)) {
    const tagEnd = openingTagEnd(code, match.index);
    if (code[tagEnd - 2] === "/") {
      out.push(code.slice(match.index, tagEnd));
      continue;
    }
    const closing = `</${tag}>`;
    const close = code.indexOf(closing, tagEnd);
    out.push(code.slice(match.index, close === -1 ? tagEnd : close + closing.length));
  }
  return out;
}

const buttonElements = (code: string) => elementsOf(code, "Button");

const BUSY_WORD = /"[A-Z][a-z]+ing(…|\.\.\.)"|"…"/;

describe("controls stay still", () => {
  it("no button swaps its label for a busy one", () => {
    const offenders = files.flatMap(({ path, code }) =>
      buttonElements(code)
        .filter((element) => {
          const children = element.slice(openingTagEnd(element, 0));
          return /\?\s*"[^"]*"\s*:/.test(children) && BUSY_WORD.test(children);
        })
        .map((element) => `${path}: ${element.replace(/\s+/g, " ").slice(0, 120)}`)
    );
    expect(offenders).toEqual([]);
  });

  it("no button swaps in a Loader icon (pass `loading` instead)", () => {
    const offenders = files.flatMap(({ path, code }) =>
      buttonElements(code)
        .filter((element) =>
          /icon=\{[^}]*\?\s*"Loader"/.test(element.slice(0, openingTagEnd(element, 0)))
        )
        .map(() => path)
    );
    expect(offenders).toEqual([]);
  });

  it("no Modal sets okText from a condition (a busy footer is a `footer` of Buttons)", () => {
    const offenders = files.filter(({ code }) => /okText=\{[^}]*\?/.test(code)).map((f) => f.path);
    expect(offenders).toEqual([]);
  });

  it("nothing outside the canvas engine sets the not-allowed cursor", () => {
    const offenders = files
      .filter(({ path }) => !path.startsWith("ornate/"))
      .filter(({ code }) => /cursor-not-allowed|cursor:\s*["']?not-allowed/.test(code))
      .map((f) => f.path);
    expect(offenders).toEqual([]);
  });

  it("no menu row explains itself with a native title (use `disabledReason`)", () => {
    const offenders = files.flatMap(({ path, code }) =>
      ["Menu.Item", "Menu.Submenu"]
        .flatMap((tag) => elementsOf(code, tag))
        // A truncated label's full text in `title` is fine; a reason (or "Name — reason") is not.
        .filter((element) => /\btitle=(\{[^}]*([Rr]eason|—)|"[^"]*—)/.test(element))
        .map((element) => `${path}: ${element.replace(/\s+/g, " ").slice(0, 120)}`)
    );
    expect(offenders).toEqual([]);
  });
});
