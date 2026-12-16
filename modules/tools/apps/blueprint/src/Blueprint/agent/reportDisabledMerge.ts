import type { RuleGroup } from "@/Blueprint/typings";
import { isRelationRuleGroup } from "@/Blueprint/utils/relation-rule-parse";
import {
  type AssetAlertingShapeRow,
  type DmsViewRef,
  type ReportAlertingShapeBuckets,
  type TimeseriesAlertingShapeRow,
  appendAssetAlertingRow,
  appendTimeseriesAlertingRow,
  ruleGroupUsesTimeseriesView,
} from "./reportAlertingShapes";
import { ruleLabelMatchesValue } from "./ruleGroupEvaluation";

export type DisabledGroupEvalPayload = {
  ruleNames?: string[];
  matches?: Array<{
    name: string;
    externalId?: string;
    resourceType?: "asset" | "timeseries";
    matchedRule: string | null;
    fill?: string;
    relationCount?: number;
    resolvedValues?: Record<string, string | number>;
  }>;
};

export type MergeDisabledGroupsResult = {
  assetAlertingShapes: AssetAlertingShapeRow[];
  timeseriesAlertingShapes: TimeseriesAlertingShapeRow[];
  disabledGroupsEvaluated: string[];
  disabledGroupsSkipped: Array<{ name: string; reason: string }>;
};

type DisabledGroupMatch = NonNullable<DisabledGroupEvalPayload["matches"]>[number];

/** Resolve rule name from blueprint rules + resolvedValues when eval omitted matchedRule. */
export function resolveEffectiveRuleNameFromGroupRules(
  group: RuleGroup,
  match: Pick<DisabledGroupMatch, "matchedRule" | "resolvedValues">
): string | null {
  if (match.matchedRule?.trim()) return match.matchedRule;
  const resolved = match.resolvedValues;
  if (!resolved || !group.rules?.length) return null;

  for (const rule of group.rules) {
    const ruleName = (rule.name || "").trim();
    if (!ruleName) continue;
    for (const val of Object.values(resolved)) {
      if (ruleLabelMatchesValue(ruleName, val)) {
        return rule.name ?? ruleName;
      }
    }
  }
  return null;
}

/**
 * Merges on-demand disabled/bundle-suppressed rule group eval results into asset/TS buckets.
 */
export function mergeDisabledGroupEvalIntoAlertingShapes(
  buckets: ReportAlertingShapeBuckets,
  _groups: RuleGroup[],
  results: Array<{
    group: RuleGroup;
    ok: boolean;
    text?: string;
    parsed?: DisabledGroupEvalPayload;
  }>,
  tsView: DmsViewRef
): MergeDisabledGroupsResult {
  const assetAlertingShapes = [...buckets.assetAlertingShapes];
  const timeseriesAlertingShapes = [...buckets.timeseriesAlertingShapes];
  const disabledGroupsEvaluated: string[] = [];
  const disabledGroupsSkipped: Array<{ name: string; reason: string }> = [];

  for (const { group, ok, text, parsed } of results) {
    if (!ok) {
      disabledGroupsSkipped.push({
        name: group.name,
        reason: (text ?? "evaluation failed").slice(0, 200),
      });
      continue;
    }
    if (!parsed) {
      disabledGroupsSkipped.push({ name: group.name, reason: "invalid evaluation response" });
      continue;
    }

    disabledGroupsEvaluated.push(group.name);
    const groupRoutesToTimeseries = ruleGroupUsesTimeseriesView(group, tsView);

    for (const match of parsed.matches ?? []) {
      const effectiveRuleName = resolveEffectiveRuleNameFromGroupRules(group, match);
      if (!effectiveRuleName) continue;

      const rule = (group.rules ?? []).find((r) => r.name === effectiveRuleName);
      const md = rule?.metadata;
      const routeAsTimeseries = groupRoutesToTimeseries || match.resourceType === "timeseries";
      const segment: Record<string, unknown> = {
        ruleGroupName: group.name,
        ruleName: rule?.name ?? effectiveRuleName,
        expression: rule?.expression,
        fill: match.fill || rule?.output?.fill,
        metadata: md && Object.keys(md).length > 0 ? { ...md } : undefined,
        ...(isRelationRuleGroup(group) ? { isRelationGroup: true } : {}),
        ...(match.relationCount != null ? { relationCount: Number(match.relationCount) } : {}),
      };

      const label = match.name;
      if (routeAsTimeseries) {
        appendTimeseriesAlertingRow(timeseriesAlertingShapes, label, segment);
      } else {
        appendAssetAlertingRow(assetAlertingShapes, label, segment);
      }
    }
  }

  return {
    assetAlertingShapes,
    timeseriesAlertingShapes,
    disabledGroupsEvaluated,
    disabledGroupsSkipped,
  };
}
