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
import { EMPTY_REVIEW, reviewUpdates } from "./updates-review";

const row = (key: string, extra: Partial<UpdateRow> = {}): UpdateRow => ({
  key,
  title: key,
  kind: "added",
  ...extra,
});

const sheet = (
  id: string,
  rows: UpdateRow[],
  extra: Partial<SheetUpdateReport> = {}
): SheetUpdateReport => {
  const group = { id: "added", label: "Added", rows };
  return {
    id,
    label: `Sheet ${id}`,
    errors: [],
    groups: [{ ...group, id: "annotations:added" }],
    changes: [{ sourceId: "annotations", sheetId: id, groups: [group], apply: vi.fn() }],
    ...extra,
  };
};

const report = (sheets: SheetUpdateReport[]): BlueprintUpdateReport => ({
  sheets,
  checkedSheetCount: sheets.length,
  errors: [],
  skipChecks: [],
});

describe("reviewUpdates", () => {
  it("sorts changes into new vs declined, excludes blocked from newCount, and marks afterDocument sheets", () => {
    expect(reviewUpdates(undefined, new Set())).toBe(EMPTY_REVIEW);

    const replaced = sheet("b", [row("v2", { kind: "version" })]);
    (replaced.changes[0] as PendingSheetUpdate).afterDocument = {
      fileReference: { space: "sp", externalId: "new.pdf" } as InstanceReference,
    };
    const current = report([
      sheet("a", [row("e1", { blocked: LOCKED_REASON }), row("e2"), row("e3")]),
      replaced,
    ]);
    const review = reviewUpdates(current, new Set([updateRowId("a", "annotations:added", "e2")]));
    expect(review.newCount).toBe(2);
    expect(review.sheets[0].declinedRows.map((r) => r.row.key)).toEqual(["e2"]);
    expect(review.sheets.map((s) => s.hasAfterView)).toEqual([false, true]);
  });
});
