import { readFileSync } from "node:fs";
import { afterAll, describe, expect, it, vi } from "vitest";

// No pdf.js in Node: sheets render from a stub image (compat-pdf-stub.ts).
vi.mock("@/ornate/shapes/file-url/pdf-to-image", async (importOriginal) =>
  (await import("./compat-pdf-stub")).withStubbedPdf(
    await importOriginal<typeof import("@/ornate/shapes/file-url/pdf-to-image")>()
  )
);

import {
  fixturesDir,
  readFixture,
  readFixtureIndex,
  reportDir,
  writeReportFile,
} from "./compat-fixtures";
import { runBlueprint } from "./compat-run";
import {
  type ScopeCheck,
  type ViewDefinitionLike,
  checkBlueprintScope,
  renderScopeCheckMarkdown,
  storedPropertiesFromLog,
} from "./scope-check";

/**
 * Release check, read-only: for every blueprint in an export, what the scope rules and the first
 * save of this version change (tags recovered, shapes each group applies to, mixed rules, deletes
 * and cleared properties). Writes `scope-check.md` to COMPAT_REPORT_DIR; nothing reaches CDF.
 *
 *   COMPAT_FIXTURES_DIR=<export dir> COMPAT_REPORT_DIR=<dir> npm run check:scope
 *
 * Optional: SCOPE_CHECK_VIEWS=<json with a `views` array of view definitions> to also list
 * approximate property matches and views whose kind changes; SCOPE_CHECK_PROJECT names the report.
 */
const dir = fixturesDir();

function readViewDefinitions(): ViewDefinitionLike[] | undefined {
  const file = process.env.SCOPE_CHECK_VIEWS;
  if (!file) return undefined;
  const parsed = JSON.parse(readFileSync(file, "utf8")) as { views?: ViewDefinitionLike[] };
  return parsed.views ?? [];
}

describe.skipIf(!dir)("scope and first-save check", () => {
  const entries = dir ? readFixtureIndex(dir).filter((entry) => entry.ok) : [];
  const views = readViewDefinitions();
  const checks: ScopeCheck[] = [];

  for (const entry of entries) {
    it(`${entry.externalId}`, async () => {
      const fixture = readFixture(dir as string, entry.externalId);
      const run = await runBlueprint(fixture, "scope-check-host");
      checks.push(
        checkBlueprintScope({
          externalId: entry.externalId,
          name: entry.name,
          loaded: run.loaded,
          reconciled: run.reconciled,
          save: run.save,
          viewDefinitions: views,
          stored: storedPropertiesFromLog(fixture.log),
        })
      );
      run.ornate.destroy();
      expect(run.reconciled).toBeDefined();
    }, 120_000);
  }

  afterAll(() => {
    const project = process.env.SCOPE_CHECK_PROJECT || "export";
    writeReportFile(
      reportDir(),
      "scope-check.md",
      renderScopeCheckMarkdown(project, checks, Boolean(views))
    );
    writeReportFile(reportDir(), "scope-check.json", JSON.stringify(checks, null, 2));
  });
});
