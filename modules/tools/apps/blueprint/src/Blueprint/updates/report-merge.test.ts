import { describe, expect, it, vi } from "vitest";

import { mergeSheetChecks } from "./report-merge";
import type { BlueprintUpdateReport, SheetUpdateReport } from "./types";

const sheet = (id: string): SheetUpdateReport => ({
  id,
  label: `Sheet ${id}`,
  groups: [],
  errors: [],
  changes: [
    {
      sourceId: "annotations",
      sheetId: id,
      groups: [],
      apply: vi.fn(() => ({ touchedKeys: [], removedKeys: [], linkChanges: [] })),
    },
  ],
});

const report = (
  sheets: SheetUpdateReport[],
  extra: Partial<BlueprintUpdateReport> = {}
): BlueprintUpdateReport => ({
  sheets,
  checkedSheetCount: 2,
  errors: [],
  skipChecks: [],
  ...extra,
});

describe("mergeSheetChecks", () => {
  it("adds what a scoped check found about a new sheet, in canvas order, leaving the rest as it was", () => {
    const a = sheet("a");
    const c = sheet("c");
    const b = sheet("b");

    const merged = mergeSheetChecks(report([a, c]), ["b"], [report([b])], ["a", "b", "c"]);

    expect(merged.sheets).toEqual([a, b, c]);
    expect(merged.sheets[0]).toBe(a);
    expect(merged.sheets[2]).toBe(c);
    expect(merged.checkedSheetCount).toBe(3);
  });

  it("replaces a sheet's earlier errors and skipped checks with the new ones", () => {
    const previous = report([], {
      errors: [
        { sourceId: "annotations", sheetId: "a", message: "still loading" },
        { sourceId: "annotations", sheetId: "z", message: "kept" },
      ],
      skipChecks: [
        { sourceId: "annotations", sheetId: "a" },
        { sourceId: "annotations", sheetId: "z" },
      ],
    });

    const merged = mergeSheetChecks(
      previous,
      ["a"],
      [report([sheet("a")], { skipChecks: [{ sourceId: "file-version", sheetId: "a" }] })],
      ["a", "z"]
    );

    expect(merged.errors).toEqual([{ sourceId: "annotations", sheetId: "z", message: "kept" }]);
    expect(merged.skipChecks).toEqual([
      { sourceId: "annotations", sheetId: "z" },
      { sourceId: "file-version", sheetId: "a" },
    ]);
    expect(merged.sheets.map((s) => s.id)).toEqual(["a"]);
  });

  it("drops a sheet that is now up to date, and puts sheets it doesn't know last", () => {
    const merged = mergeSheetChecks(
      report([sheet("a"), sheet("gone")]),
      ["a"],
      [report([])],
      ["a", "b"]
    );

    expect(merged.sheets.map((s) => s.id)).toEqual(["gone"]);
  });
});
