import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import { describe, expect, it } from "vitest";
import { rowMatchesFilters } from "./ReportsPage";

function makeRow(over: Partial<SavedBlueprintReport> = {}): SavedBlueprintReport {
  return {
    id: "r1",
    name: "Report One",
    blueprintName: "Blueprint A",
    blueprintExternalId: "bp-1",
    savedByEmail: "alice@test.com",
    savedAt: "2025-06-15T12:00:00.000Z",
    markdown: "# Report",
    ...over,
  };
}

describe("rowMatchesFilters", () => {
  const row = makeRow();

  it("matches when all filters are empty", () => {
    expect(rowMatchesFilters(row, "", "", "", "", "")).toBe(true);
  });

  it("filters by search query across name, blueprint, and author", () => {
    expect(rowMatchesFilters(row, "report one", "", "", "", "")).toBe(true);
    expect(rowMatchesFilters(row, "blueprint a", "", "", "", "")).toBe(true);
    expect(rowMatchesFilters(row, "alice", "", "", "", "")).toBe(true);
    expect(rowMatchesFilters(row, "missing", "", "", "", "")).toBe(false);
  });

  it("filters by author substring", () => {
    expect(rowMatchesFilters(row, "", "ALICE", "", "", "")).toBe(true);
    expect(rowMatchesFilters(row, "", "bob", "", "", "")).toBe(false);
  });

  it("filters by blueprint name", () => {
    expect(rowMatchesFilters(row, "", "", "blueprint", "", "")).toBe(true);
    expect(rowMatchesFilters(row, "", "", "other", "", "")).toBe(false);
  });

  it("filters by date range", () => {
    expect(rowMatchesFilters(row, "", "", "", "2025-06-15", "2025-06-15")).toBe(true);
    expect(rowMatchesFilters(row, "", "", "", "2025-06-16", "")).toBe(false);
    expect(rowMatchesFilters(row, "", "", "", "", "2025-06-14")).toBe(false);
  });
});
