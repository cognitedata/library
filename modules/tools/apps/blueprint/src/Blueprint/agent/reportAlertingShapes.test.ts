import { describe, expect, it } from "vitest";
import {
  REPORT_ALERTING_SHAPES_CAP,
  REPORT_ASSET_ALERTING_SHAPES_CAP,
  REPORT_TIMESERIES_ALERTING_SHAPES_CAP,
  type ReportAlertingShapeRow,
  capReportAlertingShapeBuckets,
  reportAlertingShapeHasAlertingFill,
  reportResourceTypeForShape,
  reportSegmentResourceType,
  ruleGroupUsesTimeseriesView,
  sortAlertingShapesForReportCap,
} from "./reportAlertingShapes";

describe("reportAlertingShapes", () => {
  it("asset and timeseries caps are independent", () => {
    expect(REPORT_ASSET_ALERTING_SHAPES_CAP).toBe(1000);
    expect(REPORT_TIMESERIES_ALERTING_SHAPES_CAP).toBe(2000);
    expect(REPORT_ALERTING_SHAPES_CAP).toBe(REPORT_ASSET_ALERTING_SHAPES_CAP);
  });

  it("capping assets does not truncate timeseries rows", () => {
    const assets = Array.from({ length: REPORT_ASSET_ALERTING_SHAPES_CAP + 10 }, (_, i) => ({
      asset: `A-${i}`,
      segments: [{ fill: "#00ff00", ruleName: "ok" }],
    }));
    const timeseries = Array.from({ length: 50 }, (_, i) => ({
      timeseries: `TS-${i}`,
      segments: [{ fill: "#ff0000", ruleName: "limit" }],
    }));
    const capped = capReportAlertingShapeBuckets({
      assetAlertingShapes: assets,
      timeseriesAlertingShapes: timeseries,
    });
    expect(capped.assetMeta.truncated).toBe(true);
    expect(capped.assetAlertingShapes).toHaveLength(REPORT_ASSET_ALERTING_SHAPES_CAP);
    expect(capped.timeseriesMeta.truncated).toBe(false);
    expect(capped.timeseriesAlertingShapes).toHaveLength(50);
  });

  it("reportSegmentResourceType uses Time Series view bindings on asset shapes", () => {
    const tsView = { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" };
    const group = {
      rules: [
        {
          propertyBinding: [
            { space: "cdf_cdm", view: "CogniteTimeSeries", version: "v1", property: "x" },
          ],
        },
      ],
    };
    expect(ruleGroupUsesTimeseriesView(group as never, tsView)).toBe(true);
    expect(
      reportSegmentResourceType(
        { shapeId: "s1", coreAssetExternalId: "a1" },
        group as never,
        tsView
      )
    ).toBe("timeseries");
  });

  it("reportResourceTypeForShape prefers timeseries when both links exist", () => {
    expect(
      reportResourceTypeForShape({
        shapeId: "s1",
        coreAssetExternalId: "asset-1",
        coreTimeseriesExternalId: "ts-1",
      })
    ).toBe("timeseries");
  });

  it("reportAlertingShapeHasAlertingFill is true when any segment has alerting fill", () => {
    const row: ReportAlertingShapeRow = {
      asset: "E-1",
      segments: [
        { fill: "#00ff00", ruleName: "ok" },
        { fill: "#ff0000", ruleName: "critical" },
      ],
    };
    expect(reportAlertingShapeHasAlertingFill(row)).toBe(true);
  });

  it("sortAlertingShapesForReportCap orders alerting fill before non-alerting", () => {
    const low: ReportAlertingShapeRow = {
      asset: "low",
      segments: [{ fill: "#00ff00", ruleName: "ok" }],
    };
    const high: ReportAlertingShapeRow = {
      asset: "high",
      segments: [{ fill: "#ff0000", ruleName: "critical" }],
    };
    const sorted = sortAlertingShapesForReportCap([low, high, low]);
    expect(sorted[0].asset).toBe("high");
    expect(sorted[sorted.length - 1].asset).toBe("low");
  });

  it("critical disabled-only row sorts ahead of many informational rows", () => {
    const criticalDisabled: ReportAlertingShapeRow = {
      asset: "E-disabled-critical",
      segments: [{ fill: "#ff0000", ruleName: "RC2", evaluationSource: "on_demand" }],
    };
    const informational: ReportAlertingShapeRow = {
      asset: "E-info",
      segments: [{ fill: "#cccccc", ruleName: "N/A" }],
    };
    const rows = [
      ...Array.from({ length: 5 }, (_, i) => ({
        asset: `info-${i}`,
        segments: informational.segments,
      })),
      criticalDisabled,
    ];
    const sorted = sortAlertingShapesForReportCap(rows);
    expect(sorted[0].asset).toBe("E-disabled-critical");
  });
});
