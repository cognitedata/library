#!/usr/bin/env node
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");

// `npm ci` must work for anyone, including CI. A machine whose npm config points the @cognite
// scope at a private registry writes that registry into the lockfile on `npm install`.
test("package-lock.json resolves packages only from the public npm registry or vendor/", () => {
  const lock = JSON.parse(fs.readFileSync(path.join(ROOT, "package-lock.json"), "utf8"));
  const elsewhere = Object.entries(lock.packages ?? {})
    .filter(([, meta]) => typeof meta.resolved === "string")
    .filter(
      ([, meta]) =>
        !meta.resolved.startsWith("https://registry.npmjs.org/") &&
        !meta.resolved.startsWith("file:vendor/")
    )
    .map(([name, meta]) => `${name} -> ${meta.resolved}`);
  assert.deepEqual(elsewhere, []);
});
