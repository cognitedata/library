import { isGroupEffectivelyEnabled } from "@/Blueprint/Blueprint/relation-eval-atom-merge";
import { canonicalizeSemanticRuleFillColor } from "@/Blueprint/agent/ruleFillOpacity";
import { DEFAULT_RULE_FILL_ALPHA } from "@/Blueprint/consts";
import type { BlueprintDefinition, Rule, RuleGroup, RuleOutput } from "@/Blueprint/typings";
import { formatValue } from "@/utils/timeseries";
import Color from "color";

import type { SparklineBand, SparklineThreshold } from "@/Blueprint/utils/sparkline-chart";
import { RELATION_AGG_SUFFIX_MAP, isRelationRuleGroup } from "./relation-rule-parse";

const RANGE_EXCEEDANCE_RE =
  /^latest_value\s*<\s*(-?[\d.]+(?:e[-+]?\d+)?)\s*\|\|\s*latest_value\s*>\s*(-?[\d.]+(?:e[-+]?\d+)?)\s*$/i;
const RANGE_IN_RANGE_RE =
  /^latest_value\s*>=\s*(-?[\d.]+(?:e[-+]?\d+)?)\s*&&\s*latest_value\s*<=\s*(-?[\d.]+(?:e[-+]?\d+)?)\s*$/i;

function normalizeRangeExpression(expression: string): string {
  return expression
    .trim()
    .replace(/\s+or\s+/gi, " || ")
    .replace(/\s+and\s+/gi, " && ");
}

function isRangeExceedanceExpression(expression: string): boolean {
  return RANGE_EXCEEDANCE_RE.test(normalizeRangeExpression(expression));
}

function isRangeInRangeExpression(expression: string): boolean {
  return RANGE_IN_RANGE_RE.test(normalizeRangeExpression(expression));
}

/** Sparkline band fill aligned with rule output fill (same alpha rules as canvas apply). */
export function sparklineBandFillFromRuleFill(fill?: string): string | undefined {
  if (!isActiveRuleFill(fill)) return undefined;
  const canonical = canonicalizeSemanticRuleFillColor(fill);
  try {
    const parsed = Color(canonical);
    if (parsed.alpha() < 1) return parsed.string();
    const isOpaquePreset =
      canonical.startsWith("#") ||
      /^rgb\s*\(/i.test(canonical.trim()) ||
      /^rgba\s*\(/i.test(canonical.trim());
    return isOpaquePreset ? parsed.alpha(DEFAULT_RULE_FILL_ALPHA).string() : parsed.string();
  } catch {
    return canonical;
  }
}

type SparklineRangeOverlay = {
  bounds: { min: number; max: number };
  exceedanceFill?: string;
  inRangeFill?: string;
};

function extractRangeOverlayFromGroup(group: RuleGroup): SparklineRangeOverlay | null {
  let exceedanceFill: string | undefined;
  let inRangeFill: string | undefined;
  let bounds: { min: number; max: number } | null = null;

  for (const rule of group.rules ?? []) {
    if (rule.type && rule.type !== "single") continue;
    const expr = rule.expression ?? "";
    if (!expr) continue;

    const parsedBounds = parseRangeExpressionBoundaries(expr);
    if (!parsedBounds) continue;
    bounds = parsedBounds;

    const bandFill = sparklineBandFillFromRuleFill(rule.output?.fill);
    if (!bandFill) continue;
    if (isRangeExceedanceExpression(expr)) exceedanceFill = bandFill;
    else if (isRangeInRangeExpression(expr)) inRangeFill = bandFill;
  }

  if (!bounds) return null;
  return { bounds, exceedanceFill, inRangeFill };
}

function resolveSparklineRangeOverlay(
  blueprint: BlueprintDefinition,
  shapeId: string,
  tsExternalId: string | null | undefined,
  ruleOutputs?: RuleOutput[]
): SparklineRangeOverlay | null {
  const groupIds = resolveEnabledTsDisplayRuleGroupIds(
    blueprint,
    shapeId,
    tsExternalId,
    ruleOutputs
  );
  for (const groupId of groupIds) {
    const group = blueprint.ruleGroups?.find((g) => g.id === groupId);
    if (!group) continue;
    const overlay = extractRangeOverlayFromGroup(group);
    if (overlay) return overlay;
  }

  const winner = pickCanvasWinningRuleOutput(ruleOutputs);
  if (!winner?.expression || !winner.id) return null;
  const winnerGroup = blueprint.ruleGroups?.find((g) => g.id === winner.id);
  if (!isSparklineVisibleRuleGroup(winnerGroup, blueprint)) return null;

  const bounds = parseRangeExpressionBoundaries(winner.expression);
  if (!bounds) return null;

  const fill = sparklineBandFillFromRuleFill(winner.fill);
  return {
    bounds,
    exceedanceFill: isRangeExceedanceExpression(winner.expression) ? fill : undefined,
    inRangeFill: isRangeInRangeExpression(winner.expression) ? fill : undefined,
  };
}

/** Range bands using rule-configured exceedance / in-range fills. */
export function sparklineBandsFromRangeBounds(
  bounds: { min: number; max: number },
  fills?: { exceedance?: string; inRange?: string }
): SparklineBand[] {
  const bands: SparklineBand[] = [];
  if (fills?.exceedance) {
    bands.push(
      { lo: Number.NEGATIVE_INFINITY, hi: bounds.min, fill: fills.exceedance },
      { lo: bounds.max, hi: Number.POSITIVE_INFINITY, fill: fills.exceedance }
    );
  }
  if (fills?.inRange) {
    bands.push({ lo: bounds.min, hi: bounds.max, fill: fills.inRange });
  }
  return bands;
}

/** Bindings that read datapoints — rule applies to time-series–linked shapes. */
export function isTimeSeriesOrientedRule(rule: Rule<RuleOutput>): boolean {
  const bindings = rule.propertyBinding ?? [];
  for (const b of bindings) {
    const ex = String(b.extractor ?? "")
      .trim()
      .toUpperCase();
    if (ex === "CURRENT_VALUE" || ex === "TIMESTAMP") return true;
  }
  return bindings.some((b) => (b.view ?? "").toLowerCase().includes("timeseries"));
}

export function isTsOrientedRuleGroup(group: RuleGroup): boolean {
  return (group.rules ?? []).some((r) => isTimeSeriesOrientedRule(r));
}

/** Only datapoint extractors — typically not meaningful for asset-linked inspector rows. */
export function isPureDatapointBindingRule(rule: Rule<RuleOutput>): boolean {
  const bindings = rule.propertyBinding ?? [];
  if (bindings.length === 0) return false;
  return bindings.every((b) => {
    const ex = String(b.extractor ?? "")
      .trim()
      .toUpperCase();
    return ex === "CURRENT_VALUE" || ex === "TIMESTAMP";
  });
}

/**
 * Rules sidebar: hide asset-only rules when a TS shape is selected (matches TS card applied rules),
 * and hide datapoint-only rules when an asset shape is selected.
 */
export function shouldShowRuleForInspectorContext(
  rule: Rule<RuleOutput>,
  instanceType: string | undefined
): boolean {
  if (!instanceType) return true;
  if (instanceType === "Time Series") return isTimeSeriesOrientedRule(rule);
  if (instanceType === "Asset") return !isPureDatapointBindingRule(rule);
  return true;
}

/** Rule group meaningful on an asset-linked canvas shape (excludes TS datapoint-only groups). */
export function isAssetContextRuleGroup(group: RuleGroup): boolean {
  return (group.rules ?? []).some((r) => shouldShowRuleForInspectorContext(r, "Asset"));
}

/** Rule group meaningful on a time-series-linked canvas shape. */
export function isTsContextRuleGroup(group: RuleGroup): boolean {
  return (group.rules ?? []).some((r) => shouldShowRuleForInspectorContext(r, "Time Series"));
}

const RELATION_AGG_SUFFIXES = Object.values(RELATION_AGG_SUFFIX_MAP);

/** Relation groups by bindings or aggregation-style expressions (`activities_any`, etc.). */
export function isRelationStyleRuleGroup(group: RuleGroup): boolean {
  if (isRelationRuleGroup(group)) return true;
  return (group.rules ?? []).some((rule) => {
    const expr = rule.expression?.trim() ?? "";
    if (!expr) return false;
    return RELATION_AGG_SUFFIXES.some((suffix) => expr.includes(suffix));
  });
}

/** Asset sidebar: asset-context groups excluding relation rules and TS-only exceedance groups. */
export function isAssetInspectorRuleGroup(group: RuleGroup): boolean {
  if (isRelationStyleRuleGroup(group)) return false;
  if (isTsOrientedRuleGroup(group) && !isAssetNamedRuleGroup(group)) return false;
  if (isAssetNamedRuleGroup(group)) return true;
  return isAssetContextRuleGroup(group);
}

/** True when rule group name/bindings indicate an asset property rule (not a pure TS threshold). */
export function isAssetNamedRuleGroup(group: RuleGroup): boolean {
  const name = (group.name ?? "").toLowerCase();
  if (name.includes("asset") && !name.includes("time series")) return true;
  return (group.rules ?? []).some((rule) =>
    (rule.propertyBinding ?? []).some((b) => {
      const view = String(b.view ?? "").toLowerCase();
      return view.includes("asset") || view.includes("cogniteasset");
    })
  );
}

/** Merge persisted shape assignments with asset-context groups that already have eval output. */
export function resolveAssetInspectorRuleGroupIds(
  blueprint: Pick<BlueprintDefinition, "ruleGroups">,
  candidateIds: string[],
  evalOutputs?: RuleOutput[]
): string[] {
  const fromEval = (evalOutputs ?? [])
    .filter((o): o is RuleOutput & { id: string } => !o.error && typeof o.id === "string")
    .map((o) => o.id)
    .filter((id) => {
      const group = blueprint.ruleGroups?.find((g) => g.id === id);
      return group && isAssetInspectorRuleGroup(group);
    });
  return [...new Set([...candidateIds, ...fromEval])];
}

/**
 * Asset inspector sidebar: asset-context rules with eval output (no relation / TS-only groups).
 */
export function filterAssetInspectorRuleGroupIds(
  blueprint: Pick<BlueprintDefinition, "ruleGroups">,
  candidateIds: string[],
  evalOutputs?: RuleOutput[]
): string[] {
  const mergedIds = resolveAssetInspectorRuleGroupIds(blueprint, candidateIds, evalOutputs);
  return mergedIds.filter((id) => {
    const group = blueprint.ruleGroups?.find((g) => g.id === id);
    if (!group || !isAssetInspectorRuleGroup(group)) return false;
    const firing = evalOutputs?.find((o) => o.id === id);
    return Boolean(firing && !firing.error);
  });
}

/**
 * Rule groups shown for a time series shape in the card and sidebar: the shape's assignments, which
 * for a linked shape are kept equal to the groups whose scope includes its series (tagged for it,
 * or "All"), plus groups that fired on it.
 */
export function resolveTsDisplayRuleGroupIds(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups">,
  shapeId: string,
  tsExternalId: string | null | undefined,
  ruleOutputs?: RuleOutput[]
): string[] {
  const fromPersistence = blueprint.shapeRuleGroups?.[shapeId] ?? [];
  const fromFiring = ruleOutputs?.length
    ? resolveTsFiredRuleGroupIdsForDisplay(blueprint, shapeId, tsExternalId, ruleOutputs)
    : [];
  return [...new Set([...fromPersistence, ...fromFiring])];
}

/**
 * Time series Inspector: the groups that apply to the series, without relation groups (those are
 * about assets). Which groups apply is decided by scope, not by group names.
 */
export function filterTsInspectorRuleGroupIds(
  blueprint: Pick<BlueprintDefinition, "ruleGroups">,
  candidateIds: string[],
  _tsExternalId: string | null | undefined,
  _evalOutputs?: RuleOutput[]
): string[] {
  return candidateIds.filter((id) => {
    const group = blueprint.ruleGroups?.find((g) => g.id === id);
    return Boolean(group) && !isRelationStyleRuleGroup(group as RuleGroup);
  });
}

const DEFAULT_RULE_FILL = "rgba(255,255,255, 0.8)";

/** Match TS canvas styling: opaque rgb on tag chips (Blueprint.tsx normalizeRgbaOpacity). */
export function normalizeTsCanvasFill(fill?: string): string | undefined {
  if (!fill) return fill;
  if (!fill.startsWith("rgba(")) return fill;
  const match = fill.match(/^rgba\(\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*,\s*([0-9.]+)\s*\)$/);
  if (!match) return fill;
  const [, r, g, b] = match;
  return `rgb(${r},${g},${b})`;
}

export function isActiveRuleFill(fill?: string): boolean {
  if (typeof fill !== "string" || fill.length === 0) return false;
  if (fill === DEFAULT_RULE_FILL || fill === "transparent") return false;
  return true;
}

/** Higher rank wins when multiple rule groups paint the same shape (red breach > green in-range). */
export function ruleFillSeverityRank(fill?: string): number {
  if (!isActiveRuleFill(fill)) return 0;
  const f = fill!.toLowerCase();
  if (f.includes("ef4444") || f.includes("239, 68, 68") || f.includes("255, 0, 0")) return 2;
  if (f.includes("22c55e") || f.includes("34, 197, 94")) return 1;
  return 1;
}

/**
 * Last fired output in evaluation array order — same merge order as canvas Object.assign.
 */
export function pickCanvasWinningRuleOutput(
  ruleOutputs: RuleOutput[] | undefined
): RuleOutput | undefined {
  let winner: RuleOutput | undefined;
  for (const output of ruleOutputs ?? []) {
    if (!output.id || output.error) continue;
    if (!isActiveRuleFill(output.fill)) continue;
    winner = output;
  }
  return winner;
}

function withTsDisplayFill(output: RuleOutput): RuleOutput {
  const fill = normalizeTsCanvasFill(output.fill);
  return fill && fill !== output.fill ? { ...output, fill } : output;
}

type RankedRuleOutput = {
  output: RuleOutput;
  severityRank: number;
  groupDisplayOrder: number;
  rulePriority: number;
  groupId: string;
};

function rulePriorityForOutput(group: RuleGroup, output: RuleOutput): number {
  const matchingRule = group.rules.find((rule) => rule.expression === output.expression);
  return matchingRule?.priority ?? Number.POSITIVE_INFINITY;
}

/** Most severe fill first, then left-hand panel order as tie-breaker. */
function compareRankedRuleOutputs(a: RankedRuleOutput, b: RankedRuleOutput): number {
  if (a.severityRank !== b.severityRank) {
    return b.severityRank - a.severityRank;
  }
  if (a.groupDisplayOrder !== b.groupDisplayOrder) {
    return a.groupDisplayOrder - b.groupDisplayOrder;
  }
  if (a.rulePriority !== b.rulePriority) {
    return a.rulePriority - b.rulePriority;
  }
  return a.groupId.localeCompare(b.groupId);
}

function tsFiredOutputsEligibleForDisplay(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups">,
  shapeId: string,
  tsExternalId: string | null | undefined,
  ruleOutputs: RuleOutput[]
): RankedRuleOutput[] {
  const allowedGroupIds = new Set(resolveTsDisplayRuleGroupIds(blueprint, shapeId, tsExternalId));
  const ranked: RankedRuleOutput[] = [];
  const seen = new Set<string>();

  for (const output of ruleOutputs) {
    if (!output.id || output.error) continue;
    if (!allowedGroupIds.has(output.id)) continue;
    if (typeof output.fill !== "string" || output.fill.length === 0) continue;

    const group = blueprint.ruleGroups?.find((g) => g.id === output.id);
    if (!group || group.enabled === false) continue;

    // Evaluation only runs a group's time series rules on a time series shape, so any output it
    // produced here colours the shape (not only numeric thresholds on CURRENT_VALUE).
    const matchingRule = group.rules.find((rule) => rule.expression === output.expression);

    const key = `${output.id}:${output.expression ?? ""}`;
    if (seen.has(key)) continue;
    seen.add(key);
    ranked.push({
      output,
      severityRank: ruleFillSeverityRank(output.fill),
      groupDisplayOrder: group.displayOrder ?? Number.POSITIVE_INFINITY,
      rulePriority: matchingRule?.priority ?? Number.POSITIVE_INFINITY,
      groupId: group.id,
    });
  }

  ranked.sort(compareRankedRuleOutputs);
  return ranked;
}

function assetFiredOutputsEligibleForDisplay(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups">,
  shapeId: string,
  ruleOutputs: RuleOutput[]
): RankedRuleOutput[] {
  // The groups evaluation ran for this shape: its outputs follow the group's scope (targeting), so
  // a diagram annotation box, which never has stored assignments, still lists the rules colouring
  // it. Stored assignments are kept for outputs evaluated before targeting knew the shape.
  const groupIds = [
    ...new Set([
      ...(blueprint.shapeRuleGroups?.[shapeId] ?? []),
      ...ruleOutputs.map((output) => output.id).filter((id): id is string => Boolean(id)),
    ]),
  ];
  const ranked: RankedRuleOutput[] = [];
  const seen = new Set<string>();

  for (const gid of groupIds) {
    const group = blueprint.ruleGroups?.find((g) => g.id === gid);
    if (!group || !isAssetContextRuleGroup(group)) continue;
    const output = ruleOutputs.find((o) => o.id === gid);
    if (!output || output.error) continue;
    if (group.enabled === false && !isActiveRuleFill(output.fill)) continue;
    if (typeof output.fill !== "string" || output.fill.length === 0) continue;

    const key = `${output.id}:${output.expression ?? ""}`;
    if (seen.has(key)) continue;
    seen.add(key);

    ranked.push({
      output,
      severityRank: ruleFillSeverityRank(output.fill),
      groupDisplayOrder: group.displayOrder ?? Number.POSITIVE_INFINITY,
      rulePriority: rulePriorityForOutput(group, output),
      groupId: group.id,
    });
  }

  ranked.sort(compareRankedRuleOutputs);
  return ranked;
}

/**
 * Asset card: all applied fired rules for this shape, sorted by fill severity
 * then group displayOrder / rule priority.
 */
export function selectAssetFiredRuleOutputsForDisplay(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups">,
  shapeId: string,
  ruleOutputs: RuleOutput[] | undefined
): RuleOutput[] {
  if (!ruleOutputs?.length || !shapeId) return [];
  return assetFiredOutputsEligibleForDisplay(blueprint, shapeId, ruleOutputs).map(
    ({ output }) => output
  );
}

/** First applied asset rule after severity / displayOrder sort — used for annotation canvas tint. */
export function pickAssetFirstAppliedRuleOutput(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups">,
  shapeId: string,
  ruleOutputs: RuleOutput[] | undefined
): RuleOutput | undefined {
  return selectAssetFiredRuleOutputsForDisplay(blueprint, shapeId, ruleOutputs)[0];
}

/**
 * TS card / sidebar: all applied fired rules for this shape, sorted by fill severity
 * then group displayOrder / rule priority, with fills normalized to match TS tag rendering.
 */
export function selectTsFiredRuleOutputsForDisplay(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups">,
  shapeId: string,
  tsExternalId: string | null | undefined,
  ruleOutputs: RuleOutput[] | undefined
): RuleOutput[] {
  if (!ruleOutputs?.length) return [];
  return tsFiredOutputsEligibleForDisplay(blueprint, shapeId, tsExternalId, ruleOutputs).map(
    ({ output }) => withTsDisplayFill(output)
  );
}

/** First applied rule after severity / displayOrder sort — used for TS reading and canvas tint. */
export function pickTsFirstAppliedRuleOutput(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups">,
  shapeId: string,
  tsExternalId: string | null | undefined,
  ruleOutputs: RuleOutput[] | undefined
): RuleOutput | undefined {
  return selectTsFiredRuleOutputsForDisplay(blueprint, shapeId, tsExternalId, ruleOutputs)[0];
}

export function resolveTsFiredRuleGroupIdsForDisplay(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups">,
  shapeId: string,
  tsExternalId: string | null | undefined,
  ruleOutputs: RuleOutput[] | undefined
): string[] {
  const ids = new Set(
    selectTsFiredRuleOutputsForDisplay(blueprint, shapeId, tsExternalId, ruleOutputs)
      .map((o) => o.id)
      .filter((id): id is string => Boolean(id))
  );
  const canvasWinner = pickCanvasWinningRuleOutput(ruleOutputs);
  if (canvasWinner?.id) ids.add(canvasWinner.id);
  return [...ids];
}

type ThresholdPairRuleLike = {
  id?: string;
  expression?: string;
  type?: string;
  output?: { fill?: string };
};

/**
 * Spreadsheet TS groups with exactly two complementary rules (breach red + safe green).
 * Range-schema (Exceedance + Within range) and legacy min/max pairs qualify.
 */
export function isComplementaryTsThresholdPair(group: {
  rules?: ThresholdPairRuleLike[];
}): boolean {
  const rules = (group.rules ?? []).filter((r) => !r.type || r.type === "single");
  if (rules.length !== 2) return false;

  if (rules.some((r) => parseRangeExpressionBoundaries(r.expression ?? "") != null)) {
    return true;
  }

  const fills = rules.map((r) => r.output?.fill ?? "");
  const hasRed = fills.some((f) => f.includes("ef4444"));
  const hasGreen = fills.some((f) => f.includes("22c55e"));
  if (!hasRed || !hasGreen) return false;

  return rules.every((r) => parseNumericThresholdFromExpression(r.expression ?? "") != null);
}

/** Parses full min–max range rules (both bounds). Returns null for single-threshold expressions. */
export function parseRangeExpressionBoundaries(
  expression: string
): { min: number; max: number } | null {
  const trimmed = expression
    .trim()
    .replace(/\s+or\s+/gi, " || ")
    .replace(/\s+and\s+/gi, " && ");
  const exceedance = trimmed.match(RANGE_EXCEEDANCE_RE);
  if (exceedance) {
    const min = Number.parseFloat(exceedance[1]);
    const max = Number.parseFloat(exceedance[2]);
    if (Number.isFinite(min) && Number.isFinite(max) && min < max) {
      return { min, max };
    }
    return null;
  }
  const inRange = trimmed.match(RANGE_IN_RANGE_RE);
  if (inRange) {
    const min = Number.parseFloat(inRange[1]);
    const max = Number.parseFloat(inRange[2]);
    if (Number.isFinite(min) && Number.isFinite(max) && min < max) {
      return { min, max };
    }
  }
  return null;
}

export function parseNumericThresholdFromExpression(expression: string): number | null {
  const trimmed = expression.trim();
  const forward = trimmed.match(/^([\w.]+)\s*(>=|<=|>|<|==|!=)\s*(-?[\d.]+(?:e[-+]?\d+)?)\s*$/i);
  if (forward) {
    const v = Number.parseFloat(forward[3]);
    return Number.isFinite(v) ? v : null;
  }
  const reverse = trimmed.match(/^(-?[\d.]+(?:e[-+]?\d+)?)\s*(>=|<=|>|<|==|!=)\s*([\w.]+)\s*$/i);
  if (reverse) {
    const v = Number.parseFloat(reverse[1]);
    return Number.isFinite(v) ? v : null;
  }
  return null;
}

function singleThresholdLine(value: number): SparklineThreshold {
  return {
    value,
    color: "#000000",
    label: formatValue(value, 2, ""),
  };
}

function isTsLatestValueRule(rule: Rule<RuleOutput>): boolean {
  if (rule.type && rule.type !== "single") return false;
  const expr = rule.expression ?? "";
  if (expr.includes("latest_value")) return true;
  return (rule.propertyBinding ?? []).some((b) => b.extractor === "CURRENT_VALUE");
}

/** True when a rule compares latest_value (or CURRENT_VALUE binding) against a numeric threshold or range. */
export function ruleHasTsThresholdExpression(rule: Rule<RuleOutput>): boolean {
  if (!isTsLatestValueRule(rule)) return false;
  const expr = rule.expression ?? "";
  return (
    parseNumericThresholdFromExpression(expr) != null ||
    parseRangeExpressionBoundaries(expr) != null
  );
}

/** Sparkline overlays only for rule groups toggled on in the rule library. */
function isSparklineVisibleRuleGroup(
  group: RuleGroup | undefined,
  blueprint: BlueprintDefinition
): boolean {
  if (!group) return false;
  return isGroupEffectivelyEnabled(group.id, blueprint);
}

function resolveEnabledTsDisplayRuleGroupIds(
  blueprint: BlueprintDefinition,
  shapeId: string,
  tsExternalId: string | null | undefined,
  ruleOutputs?: RuleOutput[]
): string[] {
  return resolveTsDisplayRuleGroupIds(blueprint, shapeId, tsExternalId, ruleOutputs).filter((id) =>
    isSparklineVisibleRuleGroup(
      blueprint.ruleGroups?.find((g) => g.id === id),
      blueprint
    )
  );
}

/** Sidebar TS alerts: same threshold eligibility as TS card / sparkline (not CURRENT_VALUE-only). */
export function isTsThresholdRuleGroupForSidebarAlerts(group: RuleGroup): boolean {
  return (group.rules ?? []).some((r) => ruleHasTsThresholdExpression(r));
}

/** Static single-limit lines from assigned TS rule groups (not tied to which rule is firing). */
function extractThresholdsFromAssignedSingleLimitGroups(
  blueprint: BlueprintDefinition,
  shapeId: string,
  tsExternalId: string | null | undefined,
  ruleOutputs?: RuleOutput[]
): SparklineThreshold[] {
  const groupIds = resolveEnabledTsDisplayRuleGroupIds(
    blueprint,
    shapeId,
    tsExternalId,
    ruleOutputs
  );
  const seen = new Set<number>();
  const out: SparklineThreshold[] = [];

  for (const groupId of groupIds) {
    const group = blueprint.ruleGroups?.find((g) => g.id === groupId);
    if (!group) continue;
    if (findRangeRuleInGroup(group)) continue;

    for (const rule of group.rules) {
      if (!isTsLatestValueRule(rule)) continue;
      const threshold = parseNumericThresholdFromExpression(rule.expression ?? "");
      if (threshold == null || seen.has(threshold)) continue;
      seen.add(threshold);
      out.push(singleThresholdLine(threshold));
    }
  }

  return out;
}

export function extractSparklineThresholds(
  blueprint: BlueprintDefinition | undefined,
  shapeId: string,
  ruleOutputs?: RuleOutput[],
  tsExternalId?: string | null
): SparklineThreshold[] {
  if (!blueprint) return [];

  const winner = pickCanvasWinningRuleOutput(ruleOutputs);
  if (winner?.id) {
    const group = blueprint.ruleGroups?.find((g) => g.id === winner.id);
    if (!isSparklineVisibleRuleGroup(group, blueprint)) {
      return extractThresholdsFromAssignedSingleLimitGroups(
        blueprint,
        shapeId,
        tsExternalId,
        ruleOutputs
      );
    }
    const isRangeGroup = Boolean(group && findRangeRuleInGroup(group));
    if (!isRangeGroup) {
      const fromWinnerExpr = parseNumericThresholdFromExpression(winner.expression ?? "");
      if (fromWinnerExpr != null) {
        return [singleThresholdLine(fromWinnerExpr)];
      }
      if (group) {
        for (const rule of group.rules) {
          if (rule.type && rule.type !== "single") continue;
          const fromRule = parseNumericThresholdFromExpression(rule.expression ?? "");
          if (fromRule != null) {
            return [singleThresholdLine(fromRule)];
          }
        }
      }
    }
  }

  return extractThresholdsFromAssignedSingleLimitGroups(
    blueprint,
    shapeId,
    tsExternalId,
    ruleOutputs
  );
}

/** Dashed min/max lines for range-type groups when a green band is shown. */
export function extractSparklineRangeBoundaryThresholds(
  band: SparklineBand | null | undefined
): SparklineThreshold[] {
  if (!band) return [];
  return [singleThresholdLine(band.lo), singleThresholdLine(band.hi)];
}

/** Single-limit dashed line from firing/assigned rules, else range boundary lines from band. */
export function resolveSparklineThresholdLines(
  blueprint: BlueprintDefinition | undefined,
  shapeId: string,
  ruleOutputs: RuleOutput[] | undefined,
  tsExternalId: string | null | undefined,
  band: SparklineBand | null | undefined
): SparklineThreshold[] {
  const fromRules = extractSparklineThresholds(blueprint, shapeId, ruleOutputs, tsExternalId);
  if (fromRules.length > 0) return fromRules;
  return extractSparklineRangeBoundaryThresholds(band);
}

function findRangeRuleInGroup(group: RuleGroup): Rule<RuleOutput> | undefined {
  return group.rules.find(
    (rule) =>
      (!rule.type || rule.type === "single") &&
      parseRangeExpressionBoundaries(rule.expression ?? "") != null
  );
}

/** Static range bands using rule-configured exceedance / in-range fills. */
export function extractSparklineBands(
  blueprint: BlueprintDefinition | undefined,
  shapeId: string,
  tsExternalId: string | null | undefined,
  ruleOutputs?: RuleOutput[]
): SparklineBand[] {
  if (!blueprint) return [];
  const overlay = resolveSparklineRangeOverlay(blueprint, shapeId, tsExternalId, ruleOutputs);
  if (!overlay) return [];
  const bands = sparklineBandsFromRangeBounds(overlay.bounds, {
    exceedance: overlay.exceedanceFill,
    inRange: overlay.inRangeFill,
  });
  return bands;
}

/** In-range band metadata (bounds + in-range fill) for threshold boundary lines. */
export function extractSparklineBand(
  blueprint: BlueprintDefinition | undefined,
  shapeId: string,
  tsExternalId: string | null | undefined,
  ruleOutputs?: RuleOutput[]
): SparklineBand | null {
  if (!blueprint) return null;
  const overlay = resolveSparklineRangeOverlay(blueprint, shapeId, tsExternalId, ruleOutputs);
  if (!overlay) return null;
  const fill = overlay.inRangeFill ?? overlay.exceedanceFill;
  if (!fill) {
    return { lo: overlay.bounds.min, hi: overlay.bounds.max, fill: "transparent" };
  }
  return { lo: overlay.bounds.min, hi: overlay.bounds.max, fill };
}
