import { compareIds } from "@/Blueprint/utils/list-order";
import type { RuleDetailValues } from "@/Blueprint/utils/rule-detail-values";

const severityRank = (severity: AssetAlertRow["severity"]) => (severity === "high risk" ? 0 : 1);
const byText = (a: string, b: string) => a.localeCompare(b, undefined, { numeric: true });

export type AssetAlertRow = {
  key: string;
  shapeKey: string;
  shapeLabel: string;
  groupName: string;
  groupId: string;
  severity: "high risk" | "medium risk";
  ruleDetails?: RuleDetailValues;
  resourceName?: string;
};

export type GroupedAssetAlertAsset = {
  key: string;
  resourceName: string;
  shapeKey: string;
  severity: "high risk" | "medium risk";
};

export type GroupedAssetAlert = {
  /** Stable key for expand/collapse (rule group id). */
  groupKey: string;
  groupName: string;
  assets: GroupedAssetAlertAsset[];
  severity: "high risk" | "medium risk";
  assetCount: number;
  /** The rule's details (basis, reference, ...): the same for every asset of the group. */
  ruleDetails?: RuleDetailValues;
};

/** One card per rule group; nested rows are unique asset names + severity. */
export function groupAssetAlertsByRule(rows: AssetAlertRow[]): GroupedAssetAlert[] {
  const byGroupId = new Map<
    string,
    {
      groupName: string;
      assets: Map<string, GroupedAssetAlertAsset>;
      ruleDetails?: RuleDetailValues;
    }
  >();
  const order: string[] = [];

  for (const row of rows) {
    const groupId = row.groupId;
    if (!byGroupId.has(groupId)) {
      byGroupId.set(groupId, {
        groupName: row.groupName,
        assets: new Map(),
      });
      order.push(groupId);
    }

    const bucket = byGroupId.get(groupId)!;
    bucket.ruleDetails ??= row.ruleDetails;
    // Deduplicate assets by resourceName (or shapeKey fallback)
    const assetLabel = row.resourceName?.trim() || `shape:${row.shapeKey}`;
    if (!bucket.assets.has(assetLabel)) {
      bucket.assets.set(assetLabel, {
        key: row.key,
        resourceName: row.resourceName?.trim() || row.shapeLabel || row.shapeKey,
        shapeKey: row.shapeKey,
        severity: row.severity,
      });
    }
  }

  const results = order.map((groupId) => {
    const { groupName, assets, ruleDetails } = byGroupId.get(groupId)!;
    const assetArray = Array.from(assets.values());
    // Sort assets: high risk first, then medium risk; within same severity sort alphabetically
    assetArray.sort(
      (a, b) =>
        severityRank(a.severity) - severityRank(b.severity) ||
        byText(a.resourceName, b.resourceName) ||
        compareIds(a.shapeKey, b.shapeKey) ||
        compareIds(a.key, b.key)
    );
    const severity: GroupedAssetAlert["severity"] = assetArray.some(
      (a) => a.severity === "high risk"
    )
      ? "high risk"
      : "medium risk";
    return {
      groupKey: groupId,
      groupName,
      assets: assetArray,
      severity,
      assetCount: assetArray.length,
      ...(ruleDetails ? { ruleDetails } : {}),
    };
  });

  // Sort rule groups: high risk first, then medium risk; within same severity sort alphabetically by name
  results.sort(
    (a, b) =>
      severityRank(a.severity) - severityRank(b.severity) ||
      byText(a.groupName, b.groupName) ||
      compareIds(a.groupKey, b.groupKey)
  );

  return results;
}

/** Time series alerts: high risk first, then by series name, rule group name and id. */
export function sortTimeSeriesAlertRows(rows: readonly AssetAlertRow[]): AssetAlertRow[] {
  const label = (row: AssetAlertRow) => row.resourceName?.trim() || row.shapeLabel || row.shapeKey;
  return [...rows].sort(
    (a, b) =>
      severityRank(a.severity) - severityRank(b.severity) ||
      byText(label(a), label(b)) ||
      byText(a.groupName, b.groupName) ||
      compareIds(a.groupId, b.groupId) ||
      compareIds(a.key, b.key)
  );
}
