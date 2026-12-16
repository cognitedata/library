import { describe, expect, it } from "vitest";
import { buildReportComparisonOverview } from "./buildReportComparisonOverview";
import type { SavedBlueprintReport } from "./reportComparisonTypes";

function row(name: string, overrides: Partial<SavedBlueprintReport> = {}): SavedBlueprintReport {
  return {
    id: "id",
    name,
    markdown: "",
    blueprintExternalId: "bp",
    blueprintName: "BP",
    savedAt: new Date().toISOString(),
    savedByEmail: "a@test.com",
    ...overrides,
  };
}

describe("buildReportComparisonOverview", () => {
  it("returns structural summary when either report lacks comparisonMetrics", () => {
    const out = buildReportComparisonOverview(row("A"), row("B"));
    expect(out.hasStructuredMetrics).toBe(false);
    expect(out.metricRows).toHaveLength(0);
    expect(out.earlierReportName).toBe("A");
    expect(out.laterReportName).toBe("B");
    expect(out.summaryBullets.length).toBeGreaterThan(0);
  });

  it("builds metric rows and insights when both have metrics", () => {
    const metrics = {
      evaluationWindowHours: 24,
      timeSeriesRulesEvaluated: 10,
      criticalRuleExceedanceMinutes: 60,
      percentTimeOutsideCritical: 5,
      uniqueAssetCount: 3,
      uniqueTimeSeriesCount: 8,
      actionItemCount: 2,
      primaryThemes: [
        {
          theme: "T1",
          condition: "c",
          reason: "r",
          operatingEnvelopeGuidance: "o",
          componentOrEquipmentDescription: "eq",
          engineeringBasis: "b",
          reference: "ref",
          recommendation: "rec",
        },
      ],
    };
    const earlier = row("Earlier", { comparisonMetrics: metrics });
    const later = row("Later", {
      comparisonMetrics: {
        ...metrics,
        criticalRuleExceedanceMinutes: 90,
        percentTimeOutsideCritical: 7,
        timeSeriesRulesEvaluated: 12,
      },
    });
    const out = buildReportComparisonOverview(earlier, later);
    expect(out.hasStructuredMetrics).toBe(true);
    expect(out.metricRows.length).toBeGreaterThanOrEqual(6);
    expect(out.equipmentInsights.length).toBe(2);
    expect(out.summaryBullets.length).toBeGreaterThan(0);
  });

  it("formats metric deltas and equal-window summary when metrics match", () => {
    const metrics = {
      evaluationWindowHours: 24,
      timeSeriesRulesEvaluated: 10,
      criticalRuleExceedanceMinutes: 60,
      percentTimeOutsideCritical: 5,
      uniqueAssetCount: 3,
      uniqueTimeSeriesCount: 8,
      actionItemCount: 2,
      primaryThemes: [],
    };
    const earlier = row("Earlier", { comparisonMetrics: metrics });
    const later = row("Later", { comparisonMetrics: { ...metrics } });
    const out = buildReportComparisonOverview(earlier, later);
    expect(out.metricRows.find((r) => r.id === "rules")?.deltaLabel).toBe("—");
    expect(out.summaryBullets.some((b) => b.includes("Key quantitative metrics match"))).toBe(true);
  });

  it("labels improved exceedance and percent-outside trends", () => {
    const base = {
      evaluationWindowHours: 24,
      timeSeriesRulesEvaluated: 10,
      criticalRuleExceedanceMinutes: 120,
      percentTimeOutsideCritical: 8,
      uniqueAssetCount: 3,
      uniqueTimeSeriesCount: 8,
      actionItemCount: 2,
      primaryThemes: [],
    };
    const earlier = row("Earlier", { comparisonMetrics: base });
    const later = row("Later", {
      comparisonMetrics: {
        ...base,
        criticalRuleExceedanceMinutes: 30,
        percentTimeOutsideCritical: 2,
        timeSeriesRulesEvaluated: 8,
        uniqueTimeSeriesCount: 6,
      },
    });
    const out = buildReportComparisonOverview(earlier, later);
    expect(out.metricRows.find((r) => r.id === "exceed")?.trend).toBe("better");
    expect(out.metricRows.find((r) => r.id === "pct")?.trend).toBe("better");
    expect(out.summaryBullets.some((b) => b.includes("decreased"))).toBe(true);
    expect(out.summaryBullets.some((b) => b.includes("improved"))).toBe(true);
  });
});
