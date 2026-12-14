#!/usr/bin/env node
/**
 * The Cognite CLI takes the app's name and id from the top of app.json ("Blueprint" /
 * `blueprint`), so a bare `npx @cognite/cli apps deploy …` on a project that overrides the
 * app id would create a second app there. Every `apps` command in the npm scripts, the scripts and the docs goes
 * through scripts/app-cli.mjs, and nothing reads `appJson.name` / `appJson.externalId` directly.
 */
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { test } from "node:test";

import { APP_CLI_COMMANDS } from "./app-cli.mjs";
import { ROOT } from "./deploy-utils.mjs";

const BARE_CLI = new RegExp(
  `(@cognite/cli|\\bcognite)(@\\S+)?\\s+apps\\s+(${APP_CLI_COMMANDS.join("|")})\\b`
);

/** @param {string} dir @param {(p: string) => boolean} keep */
function filesUnder(dir, keep) {
  if (!fs.existsSync(dir)) return [];
  return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) return filesUnder(full, keep);
    return keep(full) ? [full] : [];
  });
}

test("no npm script calls the Cognite CLI's apps commands directly", () => {
  const scripts = JSON.parse(fs.readFileSync(path.join(ROOT, "package.json"), "utf8")).scripts;
  const bare = Object.entries(scripts).filter(([, command]) => BARE_CLI.test(command));
  assert.deepEqual(bare, []);
});

test("no script or doc tells you to run the apps commands without app-cli", () => {
  const files = [
    ...filesUnder(
      path.join(ROOT, "scripts"),
      (p) => p.endsWith(".mjs") && !p.endsWith(".test.mjs")
    ),
    ...filesUnder(path.join(ROOT, "docs"), (p) => p.endsWith(".md")),
    ...["README.md", "HANDOFF.md", "SPEC.md"].map((f) => path.join(ROOT, f)).filter(fs.existsSync),
  ].filter((p) => !p.endsWith(path.join("lib", "app-cli.mjs")));
  const offenders = files.flatMap((file) =>
    fs
      .readFileSync(file, "utf8")
      .split("\n")
      .map((line, i) => ({ line, i }))
      // A line that warns against the bare call ("never a bare …") is the rule, not a use.
      .filter(({ line }) => BARE_CLI.test(line) && !/never a bare|not a bare|bare call/i.test(line))
      .map(({ line, i }) => `${path.relative(ROOT, file)}:${i + 1}: ${line.trim()}`)
  );
  assert.deepEqual(offenders, []);
});

test("the app's identity is read only through the resolver", () => {
  const sources = [
    ...filesUnder(path.join(ROOT, "src"), (p) => /\.(ts|tsx)$/.test(p) && !/\.test\.tsx?$/.test(p)),
    ...filesUnder(
      path.join(ROOT, "scripts"),
      (p) => p.endsWith(".mjs") && !p.endsWith(".test.mjs")
    ),
  ];
  const direct = /\b(appJson|appConfig)(\s+as\s+[^)]*\))?\??\.(externalId|name)\b/;
  // The resolvers themselves say in their comments what not to do.
  const resolvers = [
    path.join("src", "config", "app-identity.ts"),
    path.join("lib", "app-identity.mjs"),
  ];
  const offenders = sources
    .filter((file) => !resolvers.some((r) => file.endsWith(r)))
    .filter((file) => direct.test(fs.readFileSync(file, "utf8")))
    .map((file) => path.relative(ROOT, file));
  assert.deepEqual(offenders, []);
});
