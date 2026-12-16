import { afterAll, describe, expect, it, vi } from "vitest";

// No pdf.js in Node: sheets render from a stub image (compat-pdf-stub.ts).
vi.mock("@/ornate/shapes/file-url/pdf-to-image", async (importOriginal) =>
  (await import("./compat-pdf-stub")).withStubbedPdf(
    await importOriginal<typeof import("@/ornate/shapes/file-url/pdf-to-image")>()
  )
);

import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import { BlueprintInRecentlyDeletedError } from "@/Blueprint/service/cdf-error-utils";
import { buildPayloadDump } from "./compat-dump";
import type { BaselineReport, BlueprintReport } from "./compat-evaluate";
import { describeBaseline, evaluateBlueprint } from "./compat-evaluate";
import {
  compatVersion,
  fixturesDir,
  readFixture,
  readFixtureIndex,
  readPayloadDump,
  reportDir,
  writePayloadDump,
  writeReportFile,
} from "./compat-fixtures";
import { renderReportMarkdown } from "./compat-markdown";
import { COMPAT_USER, runBlueprint } from "./compat-run";
import { createReplayClient } from "./replay-client";

/**
 * Compatibility of this version with every existing blueprint.
 *
 * Runs only when COMPAT_FIXTURES_DIR points at an export (see README of the compat harness in
 * CODEBASE.md): each blueprint is loaded through the real BlueprintDMSService against a replaying
 * stub client, hydrated into a headless CogniteOrnate the way BlueprintPage does, exported, and
 * saved with writes captured instead of sent. Nothing ever reaches CDF.
 *
 *   COMPAT_FIXTURES_DIR=<export dir> npm run test:compat
 *
 * Optional: COMPAT_REPORT_DIR (default: the fixtures dir) for reports and payload dumps,
 * COMPAT_ONLY=<externalId>,... for a subset, COMPAT_BASELINE_VERSION (default 1.1.0) for the
 * version whose payload dump (see compat-payloads.compat.test.ts) is compared against.
 */
const dir = fixturesDir();
const version = compatVersion();
const baselineVersion = process.env.COMPAT_BASELINE_VERSION || "1.1.0";

describe.skipIf(!dir)(`existing blueprints (${version})`, () => {
  const entries = dir ? readFixtureIndex(dir) : [];
  const reports: BlueprintReport[] = [];
  const baselineReports: BaselineReport[] = [];
  const skipped: Array<{ externalId: string; outcome: string }> = [];

  for (const entry of entries.filter((e) => e.ok)) {
    it(`${entry.externalId} loads, hydrates, exports and saves without surprises`, async () => {
      const fixture = readFixture(dir as string, entry.externalId);
      const run = await runBlueprint(fixture, "compat-host");
      writePayloadDump(reportDir(), buildPayloadDump(version, run));
      const baseline = readPayloadDump(reportDir(), baselineVersion, entry.externalId);
      const report = await evaluateBlueprint({
        fixture,
        run,
        version,
        baseline,
        baselineVersion,
      });
      reports.push(report);
      if (baseline) {
        baselineReports.push(await describeBaseline(fixture, baseline, run.fullSave.upserts));
      }
      run.ornate.destroy();
      document.body.innerHTML = "";
      expect(report.checks.filter((c) => !c.ok).map((c) => c.name)).toEqual([]);
    }, 600_000);
  }

  for (const entry of entries.filter((e) => !e.ok)) {
    it(`${entry.externalId} stays in Recently deleted and is never written`, async () => {
      const fixture = readFixture(dir as string, entry.externalId);
      const replay = createReplayClient(fixture.log);
      const service = new BlueprintDMSService(replay.client, COMPAT_USER);
      await expect(service.load(fixture.externalId)).rejects.toBeInstanceOf(
        BlueprintInRecentlyDeletedError
      );
      expect(replay.writes).toHaveLength(0);
      expect(replay.stats.unmatched).toHaveLength(0);
      skipped.push({
        externalId: fixture.externalId,
        outcome:
          "in Recently deleted: loading it is refused (BlueprintInRecentlyDeletedError), nothing is written",
      });
    }, 60_000);
  }

  afterAll(() => {
    if (reports.length === 0) return;
    const partial = process.env.COMPAT_ONLY ? ".partial" : "";
    const ordered = [...reports].sort((a, b) => a.externalId.localeCompare(b.externalId));
    writeReportFile(
      reportDir(),
      `report-${version}${partial}.json`,
      JSON.stringify(
        {
          version,
          baselineVersion: ordered.some((r) => r.versionDiff) ? baselineVersion : null,
          blueprints: ordered,
          skipped,
        },
        null,
        2
      )
    );
    if (baselineReports.length > 0) {
      writeReportFile(
        reportDir(),
        `report-${baselineVersion}${partial}.json`,
        JSON.stringify(
          {
            version: baselineVersion,
            comparedWith: version,
            note: `Counts only. "preexisting" means ${version} writes the same for that stored data; anything else is where ${version} writes something different.`,
            blueprints: baselineReports.sort((a, b) => a.externalId.localeCompare(b.externalId)),
          },
          null,
          2
        )
      );
    }
    writeReportFile(
      reportDir(),
      `report${partial}.md`,
      renderReportMarkdown(
        version,
        ordered.some((r) => r.versionDiff) ? baselineVersion : undefined,
        ordered,
        skipped
      )
    );
  });
});
