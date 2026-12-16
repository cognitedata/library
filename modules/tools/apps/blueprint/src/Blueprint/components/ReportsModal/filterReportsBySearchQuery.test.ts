import { filterReportsBySearchQuery } from "@/Blueprint/components/ReportsModal/filterReportsBySearchQuery";
import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import * as datetime from "@/utils/datetime";
import { describe, expect, it, vi } from "vitest";

function row(partial: Partial<SavedBlueprintReport>): SavedBlueprintReport {
  return {
    id: partial.id ?? "id",
    name: partial.name ?? "Report",
    markdown: "",
    blueprintExternalId: partial.blueprintExternalId ?? "bp",
    blueprintName: partial.blueprintName ?? "Blueprint",
    savedAt: partial.savedAt ?? "2026-01-01T00:00:00.000Z",
    savedByEmail: partial.savedByEmail ?? "a@b.com",
    ...partial,
  };
}

describe("filterReportsBySearchQuery", () => {
  const rows = [
    row({ id: "1", name: "Q1 Safety", savedByEmail: "alice@ex.com" }),
    row({ id: "2", name: "Risk memo", savedByEmail: "bob@ex.com" }),
  ];

  it("returns all rows when query empty", () => {
    expect(filterReportsBySearchQuery(rows, "")).toEqual(rows);
    expect(filterReportsBySearchQuery(rows, "   ")).toEqual(rows);
  });

  it("filters by name case-insensitively", () => {
    expect(filterReportsBySearchQuery(rows, "safety").map((r) => r.id)).toEqual(["1"]);
  });

  it("filters by author email", () => {
    expect(filterReportsBySearchQuery(rows, "bob").map((r) => r.id)).toEqual(["2"]);
  });

  it("filters by raw savedAt when formatted label throws", () => {
    vi.spyOn(datetime, "formatSavedAt").mockImplementation(() => {
      throw new Error("bad date");
    });
    const dated = [
      row({ id: "3", name: "Other", savedAt: "2026-03-15T12:00:00.000Z" }),
      row({ id: "4", name: "Another", savedAt: "2026-01-01T00:00:00.000Z" }),
    ];
    expect(filterReportsBySearchQuery(dated, "2026-03-15").map((r) => r.id)).toEqual(["3"]);
  });

  it("filters by formatted saved-at label when available", () => {
    vi.spyOn(datetime, "formatSavedAt").mockReturnValue("Mar 15, 2026");
    const dated = [row({ id: "5", name: "Dated", savedAt: "2026-03-15T12:00:00.000Z" })];
    expect(filterReportsBySearchQuery(dated, "mar 15").map((r) => r.id)).toEqual(["5"]);
  });
});
