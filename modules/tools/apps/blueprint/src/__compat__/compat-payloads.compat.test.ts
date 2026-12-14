import { describe, expect, it, vi } from "vitest";

// No pdf.js in Node: sheets render from a stub image (compat-pdf-stub.ts).
vi.mock("@/ornate/shapes/file-url/pdf-to-image", async (importOriginal) =>
  (await import("./compat-pdf-stub")).withStubbedPdf(
    await importOriginal<typeof import("@/ornate/shapes/file-url/pdf-to-image")>()
  )
);

import { buildPayloadDump } from "./compat-dump";
import {
  compatVersion,
  fixturesDir,
  readFixture,
  readFixtureIndex,
  reportDir,
  writePayloadDump,
} from "./compat-fixtures";
import { runBlueprint } from "./compat-run";

/**
 * Writes the payload dump of the code it runs in. Self-contained (no 1.2.0-only module), so it
 * also runs in a 1.1.0 checkout: copy `src/__compat__` there, run it with
 * `COMPAT_VERSION=1.1.0`, then delete the copy. The 1.2.0 suite compares against that dump.
 */
const dir = fixturesDir();

describe.skipIf(!dir)("compat payload dump", () => {
  const entries = dir ? readFixtureIndex(dir).filter((entry) => entry.ok) : [];
  for (const entry of entries) {
    it(`dumps ${entry.externalId}`, async () => {
      const run = await runBlueprint(readFixture(dir as string, entry.externalId), "compat-dump");
      writePayloadDump(reportDir(), buildPayloadDump(compatVersion(), run));
      run.ornate.destroy();
      document.body.innerHTML = "";
      expect(run.loadWrites).toHaveLength(0);
    }, 600_000);
  }
});
