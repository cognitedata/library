import type { PropertyBinding, RuleGroup } from "@/Blueprint/typings";
import { isAlertingFill } from "@/Blueprint/utils/fill-alert";
import { type ListTruncationMeta, applyListCap } from "./listTruncation";

export type DmsViewRef = { space: string; externalId: string; version: string };

export function viewRefKey(v: Pick<DmsViewRef, "space" | "externalId" | "version">): string {
  return `${v.space}\0${v.externalId}\0${v.version}`;
}

function bindingTargetsTimeseriesView(b: PropertyBinding, tsView: DmsViewRef): boolean {
  const bindingView: DmsViewRef = { space: b.space, externalId: b.view, version: b.version };
  if (viewRefKey(bindingView) === viewRefKey(tsView)) return true;
  const viewName = b.view?.toLowerCase() ?? "";
  const tsExt = tsView.externalId.toLowerCase();
  if (viewName.includes("timeseries") || tsExt.includes(viewName)) return true;
  return false;
}

/** True when any rule in the group binds properties on the configured Time Series DMS view. */
export function ruleGroupUsesTimeseriesView(
  group: RuleGroup | undefined,
  tsView: DmsViewRef
): boolean {
  for (const rule of group?.rules ?? []) {
    for (const b of (rule.propertyBinding ?? []) as PropertyBinding[]) {
      if (bindingTargetsTimeseriesView(b, tsView)) return true;
    }
  }
  return false;
}

/** Max asset rows in get_blueprint_report_data (token budget). */
export const REPORT_ASSET_ALERTING_SHAPES_CAP = 1000;

/** Max time-series rows — independent of asset cap. */
export const REPORT_TIMESERIES_ALERTING_SHAPES_CAP = 2000;

/** @deprecated Use REPORT_ASSET_ALERTING_SHAPES_CAP */
export const REPORT_ALERTING_SHAPES_CAP = REPORT_ASSET_ALERTING_SHAPES_CAP;

export type ReportAlertingSegment = Record<string, unknown>;

export type AssetAlertingShapeRow = {
  asset: string;
  segments: ReportAlertingSegment[];
};

export type TimeseriesAlertingShapeRow = {
  timeseries: string;
  segments: ReportAlertingSegment[];
};

/** @deprecated Use AssetAlertingShapeRow — kept for sort helper compatibility */
export type ReportAlertingShapeRow = AssetAlertingShapeRow;

export type ReportAlertingShapeBuckets = {
  assetAlertingShapes: AssetAlertingShapeRow[];
  timeseriesAlertingShapes: TimeseriesAlertingShapeRow[];
};

export type CappedReportAlertingBuckets = {
  assetAlertingShapes: AssetAlertingShapeRow[];
  timeseriesAlertingShapes: TimeseriesAlertingShapeRow[];
  assetMeta: ListTruncationMeta & { cap?: number };
  timeseriesMeta: ListTruncationMeta & { cap?: number };
};

function rowHasAlertingFill(segments: ReportAlertingSegment[]): boolean {
  return segments.some((seg) => isAlertingFill(seg.fill as string | undefined));
}

function sortAssetRows(rows: AssetAlertingShapeRow[]): AssetAlertingShapeRow[] {
  return [...rows].sort((a, b) => {
    const alertDiff =
      Number(rowHasAlertingFill(b.segments)) - Number(rowHasAlertingFill(a.segments));
    if (alertDiff !== 0) return alertDiff;
    return a.asset.localeCompare(b.asset);
  });
}

function sortTimeseriesRows(rows: TimeseriesAlertingShapeRow[]): TimeseriesAlertingShapeRow[] {
  return [...rows].sort((a, b) => {
    const alertDiff =
      Number(rowHasAlertingFill(b.segments)) - Number(rowHasAlertingFill(a.segments));
    if (alertDiff !== 0) return alertDiff;
    return a.timeseries.localeCompare(b.timeseries);
  });
}

/** Sort so alerting-fill rows are kept when applyListCap truncates the tail. */
export function sortAlertingShapesForReportCap(
  rows: AssetAlertingShapeRow[]
): AssetAlertingShapeRow[] {
  return sortAssetRows(rows);
}

export function reportAlertingShapeHasAlertingFill(row: AssetAlertingShapeRow): boolean {
  return rowHasAlertingFill(row.segments);
}

export type ReportAlertingShapeCapOptions = {
  assetCap?: number;
  timeseriesCap?: number;
};

export function capReportAlertingShapeBuckets(
  buckets: ReportAlertingShapeBuckets,
  caps: ReportAlertingShapeCapOptions = {}
): CappedReportAlertingBuckets {
  const assetCap = caps.assetCap ?? REPORT_ASSET_ALERTING_SHAPES_CAP;
  const timeseriesCap = caps.timeseriesCap ?? REPORT_TIMESERIES_ALERTING_SHAPES_CAP;
  const sortedAssets = sortAssetRows(buckets.assetAlertingShapes);
  const sortedTs = sortTimeseriesRows(buckets.timeseriesAlertingShapes);
  const { items: assetAlertingShapes, ...assetMeta } = applyListCap(sortedAssets, assetCap);
  const { items: timeseriesAlertingShapes, ...timeseriesMeta } = applyListCap(
    sortedTs,
    timeseriesCap
  );
  return { assetAlertingShapes, timeseriesAlertingShapes, assetMeta, timeseriesMeta };
}

export type ReportShapeResourceHint = {
  shapeId: string;
  coreAssetExternalId?: string;
  coreTimeseriesExternalId?: string;
};

/**
 * Classify canvas shape for report row routing.
 * Time-series link wins when both asset and TS are set so TS limit groups do not
 * compete for the asset alerting cap.
 */
export function reportResourceTypeForShape(shape: ReportShapeResourceHint): "asset" | "timeseries" {
  if (shape.coreTimeseriesExternalId?.trim()) return "timeseries";
  if (shape.coreAssetExternalId?.trim()) return "asset";
  return "asset";
}

/** Route segment to TS bucket when the group binds Time Series view or the shape is TS-linked. */
export function reportSegmentResourceType(
  shape: ReportShapeResourceHint | undefined,
  group: RuleGroup | undefined,
  tsView: DmsViewRef
): "asset" | "timeseries" {
  if (ruleGroupUsesTimeseriesView(group, tsView)) return "timeseries";
  return shape ? reportResourceTypeForShape(shape) : "asset";
}

export function appendAssetAlertingRow(
  rows: AssetAlertingShapeRow[],
  asset: string,
  segment: ReportAlertingSegment
): void {
  const idx = rows.findIndex((r) => r.asset === asset);
  if (idx >= 0) {
    rows[idx].segments.push(segment);
  } else {
    rows.push({ asset, segments: [segment] });
  }
}

export function appendTimeseriesAlertingRow(
  rows: TimeseriesAlertingShapeRow[],
  timeseries: string,
  segment: ReportAlertingSegment
): void {
  const idx = rows.findIndex((r) => r.timeseries === timeseries);
  if (idx >= 0) {
    rows[idx].segments.push(segment);
  } else {
    rows.push({ timeseries, segments: [segment] });
  }
}

export type AlertingRule = {
  ruleGroupName: string;
  ruleName?: string;
  expression?: string;
  fill?: string;
  metadata?: Record<string, string>;
  isRelationGroup?: boolean;
  relationCount?: number;
  assets: string[];
  timeseries: string[];
};

function alertingRuleKey(seg: ReportAlertingSegment): string {
  return [
    String(seg.ruleGroupName ?? ""),
    String(seg.ruleName ?? ""),
    String(seg.expression ?? ""),
    String(seg.fill ?? ""),
  ].join("\0");
}

function segmentToAlertingRuleFields(
  seg: ReportAlertingSegment
): Omit<AlertingRule, "assets" | "timeseries"> {
  const md = seg.metadata;
  return {
    ruleGroupName: String(seg.ruleGroupName ?? ""),
    ruleName: seg.ruleName != null ? String(seg.ruleName) : undefined,
    expression: seg.expression != null ? String(seg.expression) : undefined,
    fill: seg.fill != null ? String(seg.fill) : undefined,
    metadata:
      md && typeof md === "object" && Object.keys(md as object).length > 0
        ? { ...(md as Record<string, string>) }
        : undefined,
    ...(seg.isRelationGroup === true ? { isRelationGroup: true } : {}),
    ...(seg.relationCount != null ? { relationCount: Number(seg.relationCount) } : {}),
  };
}

/**
 * Deduplicates fired rule variants from capped asset/TS rows into a flat rule-centric list.
 */
export function convertToAlertingRules(
  assetRows: AssetAlertingShapeRow[],
  tsRows: TimeseriesAlertingShapeRow[]
): AlertingRule[] {
  const ruleMap = new Map<string, AlertingRule>();

  const ensureRule = (seg: ReportAlertingSegment): AlertingRule => {
    const k = alertingRuleKey(seg);
    let rule = ruleMap.get(k);
    if (!rule) {
      rule = { ...segmentToAlertingRuleFields(seg), assets: [], timeseries: [] };
      ruleMap.set(k, rule);
    }
    return rule;
  };

  for (const { asset, segments } of assetRows) {
    for (const seg of segments) {
      const rule = ensureRule(seg);
      if (!rule.assets.includes(asset)) {
        rule.assets.push(asset);
      }
    }
  }

  for (const { timeseries, segments } of tsRows) {
    for (const seg of segments) {
      const rule = ensureRule(seg);
      if (!rule.timeseries.includes(timeseries)) {
        rule.timeseries.push(timeseries);
      }
    }
  }

  return Array.from(ruleMap.values()).sort((a, b) => {
    const aAlert = isAlertingFill(a.fill) ? 0 : 1;
    const bAlert = isAlertingFill(b.fill) ? 0 : 1;
    if (aAlert !== bAlert) return aAlert - bAlert;
    return (a.ruleGroupName ?? "").localeCompare(b.ruleGroupName ?? "");
  });
}
