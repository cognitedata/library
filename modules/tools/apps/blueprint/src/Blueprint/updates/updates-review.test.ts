import { LOCKED_REASON } from "@/ornate/lock/frozen";
import type { InstanceReference } from "@/utils/cdf/instance-reference";
import { describe, expect, it, vi } from "vitest";

import { updateRowId } from "./blueprint-updates";
import type {
  BlueprintUpdateReport,
  PendingSheetUpdate,
  SheetUpdateReport,
  UpdateRow,
} from "./types";
import { EMPTY_REVIEW, reportRowIds, reviewUpdates, unreadRowPrefixes } from "./updates-review";

const row = (key: string, extra: Partial<UpdateRow> = {}): UpdateRow => ({
  key,
  title: key,
  kind: "added",
  ...extra,
});

const sheet = (id: string, rows: UpdateRow[], extra: Partial<SheetUpdateReport> = {}) => {
  const group = { id: "added", label: "Added", rows };
  return {
    id,
    label: `Sheet ${id}`,
    errors: [],
    groups: [{ ...group, id: "annotations:added" }],
    changes: [
      {
        sourceId: "annotations",
        sheetId: id,
        groups: [group],
        apply: vi.fn(() => ({ touchedKeys: [], removedKeys: [], linkChanges: [] })),
      },
    ],
    ...extra,
  } satisfies SheetUpdateReport;
};

const report = (sheets: SheetUpdateReport[]): BlueprintUpdateReport => ({
  sheets,
  checkedSheetCount: sheets.length,
  errors: [],
  skipChecks: [],
});

describe("reviewUpdates", () => {
  const id = (sheetId: string, key: string) => updateRowId(sheetId, "annotations:added", key);

  it("has nothing before the first check", () => {
    expect(reviewUpdates(undefined, new Set())).toBe(EMPTY_REVIEW);
  });

  it("sorts the changes of each sheet into New and Declined, and counts only the new ones", () => {
    const current = report([sheet("a", [row("e1"), row("e2")]), sheet("b", [row("e3")])]);

    const review = reviewUpdates(current, new Set([id("a", "e2")]));

    expect(review.newCount).toBe(2);
    expect(review.sheets.map((s) => [s.id, s.newRows.map((r) => r.row.key)])).toEqual([
      ["a", ["e1"]],
      ["b", ["e3"]],
    ]);
    expect(review.sheets[0].declinedRows.map((r) => [r.row.key, r.declined])).toEqual([
      ["e2", true],
    ]);
  });

  it("lists blocked changes as new but doesn't count them", () => {
    const review = reviewUpdates(
      report([sheet("a", [row("e1", { blocked: LOCKED_REASON }), row("e2")])]),
      new Set()
    );

    expect(review.sheets[0].newRows).toHaveLength(2);
    expect(review.newCount).toBe(1);
  });

  it("shows the Before / After choice only for a sheet whose document is replaced", () => {
    const plain = sheet("a", [row("e1")]);
    const replaced = sheet("b", [row("v2", { kind: "version" })]);
    (replaced.changes[0] as PendingSheetUpdate).afterDocument = {
      fileReference: { space: "sp", externalId: "new.pdf" } as InstanceReference,
    };

    const review = reviewUpdates(report([plain, replaced]), new Set());

    expect(review.sheets.map((s) => s.hasAfterView)).toEqual([false, true]);
  });

  it("carries a sheet's problems and notes", () => {
    const review = reviewUpdates(
      report([sheet("a", [], { errors: ["Its document couldn't be opened."], notes: ["Note"] })]),
      new Set()
    );

    expect(review.sheets[0]).toMatchObject({
      errors: ["Its document couldn't be opened."],
      notes: ["Note"],
      newRows: [],
    });
    expect(review.newCount).toBe(0);
  });
});

describe("reportRowIds", () => {
  it("lists every change of the report", () => {
    const ids = reportRowIds(report([sheet("a", [row("e1")]), sheet("b", [row("e2")])]));
    expect([...ids]).toEqual(["a|annotations:added|e1", "b|annotations:added|e2"]);
    expect(reportRowIds(undefined).size).toBe(0);
  });

  describe("unreadRowPrefixes", () => {
    it("names the sheets and sources the check could not look at", () => {
      const prefixes = unreadRowPrefixes({
        ...report([]),
        errors: [{ sourceId: "annotations", sheetId: "a", message: "m" }],
        skipChecks: [{ sourceId: "annotations", sheetId: "b" }],
      });

      expect(prefixes).toEqual(["a|annotations:", "b|annotations:"]);
      // They match the ids of that source's changes on that sheet, and nothing else.
      const id = updateRowId("a", "annotations:added", "e1");
      expect(prefixes.some((prefix) => id.startsWith(prefix))).toBe(true);
      expect(
        prefixes.some((prefix) => updateRowId("a", "file-version:version", "v").startsWith(prefix))
      ).toBe(false);
      expect(
        prefixes.some((prefix) => updateRowId("ab", "annotations:added", "e1").startsWith(prefix))
      ).toBe(false);
    });
  });
});
