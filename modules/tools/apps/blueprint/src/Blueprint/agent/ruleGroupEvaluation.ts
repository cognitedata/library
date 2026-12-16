/**
 * Shared rule-group evaluation for evaluate_rule_group and query_rule_group_intersection. Uses the
 * canvas's own targeting, value reader and rule context, so the agent and the canvas agree.
 */

import {
  type EvalRuleGroupContext,
  type LinkedShapeAttrs,
  buildCandidateAssetViewReferences,
  linkedRefFromShapeAttrs,
  resolveEvalRuleGroupIdsForShape,
  resolveLinkedAssetSpaces,
} from "@/Blueprint/Blueprint/useRuleGroupEvaluation.lib";
import { resolveShapeMatchDisplayName } from "@/Blueprint/agent/canvasShapeScope";
import {
  type AppSettings,
  getAppSettingsFromNode,
  resolvedAppView,
} from "@/Blueprint/service/app-settings.service";
import type {
  BlueprintDefinition,
  PropertyBinding,
  Rule,
  RuleGroup,
  RuleOutput,
} from "@/Blueprint/typings";
import { inheritDiagramAnnotationShapeRuleGroups } from "@/Blueprint/utils/getBulkRuleGroupIds";
import { computeRelationAggregation } from "@/Blueprint/utils/relation-aggregation";
import { isFileUrlContainerShapeKey } from "@/Blueprint/utils/relation-badge-from-cache";
import {
  type RelationQueryResult,
  queryReverseRelationsBatch,
  relationFetchDedupeKey,
} from "@/Blueprint/utils/relation-query";
import {
  RELATION_AGG_SUFFIX_MAP,
  isRelationRuleGroup,
  primaryRelationBindingForRule,
  relationContextKeyForExpression,
} from "@/Blueprint/utils/relation-rule-parse";
import {
  bindingValueFor,
  buildRuleContext,
  normalizeRuleValue,
  ruleFires,
} from "@/Blueprint/utils/rule-context";
import { type ViewKinds, buildRuleTargeting, rulesForKind } from "@/Blueprint/utils/rule-targeting";
import { type OrnateExport, flattenOrnateExport } from "@/ornate/ornate";
import type { ViewReference } from "@/utils/cdf";
import { type LinkedShapeRef, fetchBindingValues } from "@/utils/cdf/data-sources/binding-values";
import { buildDataSourceCatalog, loadBindingViewIndex } from "@/utils/cdf/data-sources/catalog";
import { type RuleValue, bindingIssues } from "@/utils/cdf/data-sources/resolve-binding";
import type { CogniteClient } from "@cognite/sdk";

export type RuleGroupShapeMatch = {
  name: string;
  /** Linked asset or time series external id (dedupe key). */
  externalId: string;
  matchedRule: string | null;
  resolvedValues: Record<string, RuleValue>;
  fill?: string;
  relationCount?: number;
};

export type EvaluateOneRuleGroupData = {
  groupName: string;
  enabled: boolean;
  ruleNames: string[];
  expressionMatchCount: number;
  normalizedMatchCount: number;
  matches: RuleGroupShapeMatch[];
  shapesAssigned: number;
  shapesWithData: number;
  /** Why a rule reads nothing: a property that isn't in its view or the views that extend it. */
  bindingIssues?: string[];
};

/** Messages for the group's bindings that can never read a value (empty when all can). */
async function groupBindingIssues(
  sdk: CogniteClient,
  group: RuleGroup,
  kinds: ViewKinds
): Promise<string[]> {
  const rules = (group.rules ?? []).filter((rule) =>
    rulesForKind(group, "asset", kinds).includes(rule)
  );
  const index = await loadBindingViewIndex(
    sdk,
    rules.flatMap((rule) => rule.propertyBinding ?? [])
  );
  const messages = rules.flatMap((rule) => bindingIssues(rule, index).map((i) => i.message));
  return [...new Set(messages)];
}

export type EvaluateOneRuleGroupResult =
  | { ok: true; data: EvaluateOneRuleGroupData }
  | { ok: false; text: string };

/** Prefer parenthetical canonical when user writes "label (PS8-PI0003E)". */
export function parseAssetNameQueries(raw: string): string[] {
  const trimmed = raw.trim();
  if (!trimmed) return [];
  const paren = trimmed.match(/\(([^)]+)\)\s*$/);
  if (paren?.[1]) {
    const canonical = paren[1].trim();
    const prefix = trimmed.slice(0, paren.index).trim();
    return [canonical, prefix].filter(Boolean);
  }
  return [trimmed];
}

/** Exact canvas name match only (no substring) — avoids "03E" matching "E-803E". */
export function resolveAssetExternalIdsFromNames(
  liveOrnate: OrnateExport | undefined,
  assetNames: unknown
): Set<string> {
  if (!Array.isArray(assetNames) || assetNames.length === 0) return new Set();

  const queries = new Set<string>();
  for (const n of assetNames) {
    for (const q of parseAssetNameQueries(String(n))) {
      if (q) queries.add(q.toLowerCase());
    }
  }

  const ids = new Set<string>();
  const flat = flattenOrnateExport(liveOrnate ?? ({} as OrnateExport));
  for (const node of flat) {
    const attrs = node.attrs ?? {};
    const ext = String(attrs.coreAssetExternalId ?? "").trim();
    if (!ext) continue;
    const nm = String(attrs.coreAssetName ?? attrs.name ?? "")
      .trim()
      .toLowerCase();
    for (const q of queries) {
      if (nm === q || ext.toLowerCase() === q) {
        ids.add(ext);
        break;
      }
    }
  }
  return ids;
}

/** Optional post-eval scope for evaluate_rule_group (assetExternalIds and/or assetNames). */
export function filterRuleGroupMatchesByAssetScope(
  matches: RuleGroupShapeMatch[],
  assetExternalIds: unknown,
  scopeOptions?: {
    assetNames?: unknown;
    liveOrnate?: OrnateExport;
  }
): { filteredMatches: RuleGroupShapeMatch[]; scoped: boolean } {
  const hasIds = Array.isArray(assetExternalIds);
  const hasNames = Array.isArray(scopeOptions?.assetNames) && scopeOptions.assetNames.length > 0;

  if (!hasIds && !hasNames) {
    return { filteredMatches: matches, scoped: false };
  }

  const scope = new Set<string>();
  if (hasIds) {
    for (const id of assetExternalIds as unknown[]) scope.add(String(id));
  }
  if (hasNames) {
    for (const id of resolveAssetExternalIdsFromNames(
      scopeOptions?.liveOrnate,
      scopeOptions?.assetNames
    )) {
      scope.add(id);
    }
  }

  return {
    filteredMatches: matches.filter((m) => scope.has(m.externalId)),
    scoped: true,
  };
}

/** A sort value; a missing or non-numeric value sorts last, never as 0. */
function numericResolvedValue(resolvedValues: Record<string, RuleValue>, field: string): number {
  const raw = resolvedValues[field];
  if (typeof raw === "number" && Number.isFinite(raw)) return raw;
  const n = typeof raw === "string" && raw.trim() !== "" ? Number(raw) : Number.NaN;
  if (Number.isFinite(n)) return n;

  const fuzzyKey = findMatchingProperty(field, Object.keys(resolvedValues));
  if (fuzzyKey && fuzzyKey !== field) {
    const fuzzyRaw = resolvedValues[fuzzyKey];
    if (typeof fuzzyRaw === "number" && Number.isFinite(fuzzyRaw)) return fuzzyRaw;
    const fuzzyN =
      typeof fuzzyRaw === "string" && fuzzyRaw.trim() !== "" ? Number(fuzzyRaw) : Number.NaN;
    if (Number.isFinite(fuzzyN)) return fuzzyN;
  }
  return Number.NEGATIVE_INFINITY;
}

/** Whether a rule expression fires on `context` (the shared `ruleFires`, gradients included). */
export function evaluateRuleExpressionForAgent(
  expr: string,
  type: string | undefined,
  context: Record<string, RuleValue>
): boolean {
  return ruleFires({ expression: expr, type: type as Rule<RuleOutput>["type"] }, context);
}

/**
 * Find the best matching property name from available properties.
 * Uses fuzzy matching (exact → case-insensitive → substring).
 */
function findMatchingProperty(
  requestedProperty: string,
  availableProperties: string[]
): string | undefined {
  if (availableProperties.includes(requestedProperty)) {
    return requestedProperty;
  }

  const lower = requestedProperty.toLowerCase();
  const candidates: { property: string; score: number }[] = [];

  for (const available of availableProperties) {
    const availLower = available.toLowerCase();

    if (availLower === lower) {
      candidates.push({ property: available, score: 100 });
    } else if (availLower.includes(lower) || lower.includes(availLower)) {
      candidates.push({ property: available, score: 80 });
    } else if (
      lower.length > 6 &&
      availLower.length > 6 &&
      lower.substring(0, 6) === availLower.substring(0, 6)
    ) {
      candidates.push({ property: available, score: 70 });
    }
  }

  if (candidates.length > 0) {
    candidates.sort((a, b) => b.score - a.score);
    return candidates[0].property;
  }

  return undefined;
}

/** Sort by resolvedValues field (desc) and optionally cap to top N for evaluate_rule_group. */
export function sortAndCapRuleGroupMatches(
  matches: RuleGroupShapeMatch[],
  sortByResolvedValueField: unknown,
  topN: unknown
): {
  matches: RuleGroupShapeMatch[];
  sorted: boolean;
  capped: boolean;
  sortedByResolvedValueField?: string;
  sortWarning?: string;
} {
  const sortField =
    typeof sortByResolvedValueField === "string" ? sortByResolvedValueField.trim() : "";
  const limit =
    typeof topN === "number" && Number.isFinite(topN) && topN > 0 ? Math.floor(topN) : null;

  let out = matches;
  let sorted = false;
  let matchedSortField: string | undefined;
  let sortWarning: string | undefined;

  if (sortField) {
    if (matches.length > 0) {
      const availableKeys = Object.keys(matches[0].resolvedValues);
      const fuzzyKey = findMatchingProperty(sortField, availableKeys);
      if (fuzzyKey) {
        matchedSortField = fuzzyKey;
      } else {
        sortWarning = `sortByResolvedValueField "${sortField}" did not match any resolved value key. Available keys: [${availableKeys.join(", ")}]. Results may not be in the requested order.`;
      }
    }

    if (matchedSortField) {
      const sortKey = matchedSortField;
      out = [...out].sort(
        (a, b) =>
          numericResolvedValue(b.resolvedValues, sortKey) -
          numericResolvedValue(a.resolvedValues, sortKey)
      );
      sorted = true;
    }
  }

  let capped = false;
  if (limit !== null) {
    out = out.slice(0, limit);
    capped = true;
  }

  const result: {
    matches: RuleGroupShapeMatch[];
    sorted: boolean;
    capped: boolean;
    sortedByResolvedValueField?: string;
    sortWarning?: string;
  } = { matches: out, sorted, capped };

  if (matchedSortField) {
    result.sortedByResolvedValueField = matchedSortField;
  }
  if (sortWarning) {
    result.sortWarning = sortWarning;
  }

  return result;
}

export function valuesEqualNormalized(a: RuleValue, b: RuleValue): boolean {
  if (a === b) return true;
  const sa = String(a).trim();
  const sb = String(b).trim();
  if (sa.toLowerCase() === sb.toLowerCase()) return true;
  const na = Number(a);
  const nb = Number(b);
  if (!Number.isNaN(na) && !Number.isNaN(nb) && na === nb) return true;
  return false;
}

export function coerceResolvedContext(
  resolved: Record<string, RuleValue>
): Record<string, RuleValue> {
  const out: Record<string, RuleValue> = {};
  for (const [k, v] of Object.entries(resolved)) {
    if (typeof v === "string" && v.trim() !== "" && !Number.isNaN(Number(v))) {
      out[k] = Number(v);
    } else {
      out[k] = v;
    }
  }
  return out;
}

export function ruleLabelMatchesValue(ruleName: string, val: RuleValue): boolean {
  if (valuesEqualNormalized(ruleName, val)) return true;
  for (const tok of ruleName.split(/\s+/)) {
    if (tok.length >= 1 && valuesEqualNormalized(tok, val)) return true;
    const tokWithoutRc = tok.replace(/^RC/i, "");
    if (tokWithoutRc && tokWithoutRc !== tok && valuesEqualNormalized(tokWithoutRc, val)) {
      return true;
    }
  }
  const withoutRc = ruleName.replace(/^RC/i, "").trim();
  if (withoutRc && withoutRc !== ruleName && valuesEqualNormalized(withoutRc, val)) {
    return true;
  }
  const trailingNum = ruleName.match(/(\d+)\s*$/);
  if (trailingNum && valuesEqualNormalized(trailingNum[1], val)) return true;
  return false;
}

function tryLabelInferenceMatch(
  rule: Rule<RuleOutput>,
  resolved: Record<string, RuleValue>
): boolean {
  const ruleName = (rule.name || "").trim();
  if (!ruleName) return false;
  for (const val of Object.values(resolved)) {
    if (ruleLabelMatchesValue(ruleName, val)) return true;
  }
  return false;
}

export function runFormatNormalizationPass(
  rules: Rule<RuleOutput>[],
  unmatchedShapes: Array<{
    name: string;
    externalId: string;
    resolvedValues: Record<string, RuleValue>;
  }>
): RuleGroupShapeMatch[] {
  const normalized: RuleGroupShapeMatch[] = [];
  for (const shape of unmatchedShapes) {
    const coerced = coerceResolvedContext(shape.resolvedValues);
    for (let rIdx = 0; rIdx < rules.length; rIdx++) {
      const rule = rules[rIdx];
      const expr = rule.expression || "";
      let matched = false;
      if (expr) {
        try {
          matched = evaluateRuleExpressionForAgent(expr, rule.type, coerced);
        } catch {
          matched = false;
        }
      }
      if (!matched) {
        matched = tryLabelInferenceMatch(rule, shape.resolvedValues);
      }
      if (matched) {
        const ruleName = rule.name || `Rule ${rIdx + 1}`;
        normalized.push({
          name: shape.name,
          externalId: shape.externalId,
          matchedRule: ruleName,
          resolvedValues: shape.resolvedValues,
        });
        break;
      }
    }
  }
  return normalized;
}

export function applyResolvedValueFilter(
  matches: RuleGroupShapeMatch[],
  filter: Record<string, unknown> | undefined
): RuleGroupShapeMatch[] {
  if (!filter || Object.keys(filter).length === 0) return matches;
  return matches.filter((m) => {
    for (const [key, expected] of Object.entries(filter)) {
      if (expected !== null && typeof expected === "object") continue;
      let actual = m.resolvedValues[key];
      if (actual === undefined) {
        const fuzzyKey = findMatchingProperty(key, Object.keys(m.resolvedValues));
        if (fuzzyKey) actual = m.resolvedValues[fuzzyKey];
      }
      if (actual === undefined) continue;
      if (typeof expected === "string" || typeof expected === "number") {
        if (!valuesEqualNormalized(actual, expected)) return false;
      } else if (expected != null) {
        if (!valuesEqualNormalized(actual, String(expected))) return false;
      } else {
        return false;
      }
    }
    return true;
  });
}

export function intersectMatchesByName(sets: RuleGroupShapeMatch[][]): RuleGroupShapeMatch[] {
  if (sets.length === 0) return [];
  if (sets.length === 1) return [...sets[0]];

  const countByName = new Map<string, { match: RuleGroupShapeMatch; count: number }>();
  for (const set of sets) {
    const seenInSet = new Set<string>();
    for (const m of set) {
      if (seenInSet.has(m.name)) continue;
      seenInSet.add(m.name);
      const prev = countByName.get(m.name);
      if (prev) {
        prev.count += 1;
      } else {
        countByName.set(m.name, { match: m, count: 1 });
      }
    }
  }
  const need = sets.length;
  return Array.from(countByName.values())
    .filter((e) => e.count >= need)
    .map((e) => e.match)
    .sort((a, b) => a.name.localeCompare(b.name));
}

function shapeIdFromOrnateNode(n: { attrs?: Record<string, unknown> }): string | undefined {
  const id = n.attrs?.id;
  return id != null ? String(id) : undefined;
}

type PreparedGroupShapes = {
  group: RuleGroup;
  kinds: ViewKinds;
  shapeMap: Map<string, { attrs?: Record<string, unknown> }>;
  assignedShapeIds: string[];
  linkedRefs: Map<string, LinkedShapeRef>;
  timeSeriesView: ViewReference;
};

/**
 * The shapes a rule group applies to, decided exactly as the canvas decides them
 * (`resolveEvalRuleGroupIdsForShape` over the same catalog), with their linked nodes' spaces
 * resolved the same way. When several groups share the name, the first that applies to any shape
 * is used.
 */
async function prepareGroupShapes(
  candidates: RuleGroup[],
  blueprint: BlueprintDefinition,
  sdk: CogniteClient,
  liveOrnate: OrnateExport | undefined,
  appSettings: AppSettings
): Promise<PreparedGroupShapes | { initializing: true }> {
  const assetView = resolvedAppView(appSettings, "Asset");
  const timeSeriesView = resolvedAppView(appSettings, "Time Series");
  const fileView = resolvedAppView(appSettings, "File");
  const catalog = await buildDataSourceCatalog(sdk, {
    kind: "asset",
    configuredView: assetView,
    ruleGroups: blueprint.ruleGroups,
  });
  const kinds = catalog.bindingViewKinds;

  const shapesSource = liveOrnate ?? blueprint.ornateShapes;
  const flat = flattenOrnateExport(shapesSource ?? ({} as OrnateExport));
  const shapeMap = new Map<string, { attrs?: Record<string, unknown> }>();
  for (const n of flat) {
    const sid = shapeIdFromOrnateNode(n);
    if (sid) shapeMap.set(sid, n);
  }
  if (
    shapeMap.size > 0 &&
    !flat.some((n) => n.attrs?.coreAssetExternalId || n.attrs?.coreTimeseriesExternalId)
  ) {
    return { initializing: true };
  }

  const allRefs = new Map<string, LinkedShapeRef>();
  for (const [sid, node] of shapeMap) {
    const ref = linkedRefFromShapeAttrs(node.attrs as LinkedShapeAttrs | undefined, {
      assetSpace: assetView.space,
      timeSeriesSpace: timeSeriesView.space,
      fileSpace: fileView.space,
    });
    if (ref) allRefs.set(sid, ref);
  }
  const bp: BlueprintDefinition = { ...blueprint, ornateShapes: shapesSource as never };
  const context: EvalRuleGroupContext = {
    blueprint: bp,
    effectiveShapeRuleGroups: inheritDiagramAnnotationShapeRuleGroups({
      ornateShapes: bp.ornateShapes ?? [],
      shapeRuleGroups: bp.shapeRuleGroups ?? {},
      ruleGroups: bp.ruleGroups ?? [],
      ruleBundles: bp.ruleBundles,
    }),
    stage: undefined,
    targeting: buildRuleTargeting(bp, kinds),
    linkedRefByShapeKey: allRefs,
  };
  const groupsByShape = new Map<string, string[]>();
  for (const sid of shapeMap.keys()) {
    if (isFileUrlContainerShapeKey(bp, sid)) continue;
    groupsByShape.set(sid, resolveEvalRuleGroupIdsForShape(sid, context));
  }

  let group = candidates[0];
  let assignedShapeIds: string[] = [];
  for (const candidate of candidates) {
    const ids = [...groupsByShape]
      .filter(([, ids]) => ids.includes(candidate.id))
      .map(([sid]) => sid);
    if (ids.length > 0) {
      group = candidate;
      assignedShapeIds = ids;
      break;
    }
  }

  const linkedRefs = new Map<string, LinkedShapeRef>();
  for (const sid of assignedShapeIds) {
    const ref = allRefs.get(sid);
    if (ref) linkedRefs.set(sid, ref);
  }
  await resolveLinkedAssetSpaces(
    sdk,
    linkedRefs,
    buildCandidateAssetViewReferences(assetView, blueprint.ruleGroups, kinds)
  );
  return { group, kinds, shapeMap, assignedShapeIds, linkedRefs, timeSeriesView };
}

function groupsNamed(groups: RuleGroup[] | undefined, name: string): RuleGroup[] {
  const wanted = name.trim().toLowerCase();
  return (groups ?? []).filter((g) => g.name.trim().toLowerCase() === wanted);
}

function emptyResult(group: RuleGroup): EvaluateOneRuleGroupResult {
  return {
    ok: true,
    data: {
      groupName: group.name,
      enabled: group.enabled !== false,
      ruleNames: (group.rules ?? []).map((r, i) => r.name || `Rule ${i + 1}`),
      expressionMatchCount: 0,
      normalizedMatchCount: 0,
      matches: [],
      shapesAssigned: 0,
      shapesWithData: 0,
    },
  };
}

const STILL_INITIALIZING =
  "Blueprint is still initializing — asset links are not yet available. Please call this tool again in a moment.";

/** Property names a rule's expression may use: its bindings' (relation ones as context keys). */
function rulePropertyNames(rule: Rule<RuleOutput>): string[] {
  return (rule.propertyBinding ?? []).map((b) =>
    b.relationType === "reverse_direct"
      ? (relationContextKeyForExpression(b, rule.expression) ?? b.property)
      : b.property
  );
}

/**
 * Evaluates one rule group against live DMS + CDF data, the way the canvas does: the same shapes
 * (rule targeting), the same values (shared data-source reader) and the same rule context. Returns
 * only matched shapes (expression-fired or format-normalized), never raw unmatched rows.
 */
export async function evaluateOneRuleGroup(
  args: { ruleGroupName: string },
  blueprint: BlueprintDefinition,
  sdk: CogniteClient,
  liveOrnate?: OrnateExport,
  appSettings: AppSettings = getAppSettingsFromNode()
): Promise<EvaluateOneRuleGroupResult> {
  const ruleGroupName = String(args.ruleGroupName || "").trim();
  if (!ruleGroupName) return { ok: false, text: "ruleGroupName is required." };
  const candidates = groupsNamed(blueprint.ruleGroups, ruleGroupName);
  if (candidates.length === 0) {
    return { ok: false, text: `No rule group named "${ruleGroupName}".` };
  }

  try {
    const prepared = await prepareGroupShapes(candidates, blueprint, sdk, liveOrnate, appSettings);
    if ("initializing" in prepared) return { ok: false, text: STILL_INITIALIZING };
    const { group, kinds, shapeMap, assignedShapeIds, linkedRefs, timeSeriesView } = prepared;
    const rules = group.rules ?? [];
    const ruleNames = rules.map((r, i) => r.name || `Rule ${i + 1}`);
    if (assignedShapeIds.length === 0) return emptyResult(group);

    const bindingsByShape = new Map<string, PropertyBinding[]>();
    for (const [sid, ref] of linkedRefs) {
      bindingsByShape.set(
        sid,
        rulesForKind(group, ref.resourceType, kinds).flatMap((rule) => rule.propertyBinding ?? [])
      );
    }
    const fetched = await fetchBindingValues(sdk, {
      bindingsByShape,
      linkedRefs,
      timeSeriesView,
      bindingViewKinds: kinds,
    });

    const expressionMatches: RuleGroupShapeMatch[] = [];
    const unmatchedWithData: Array<{
      name: string;
      externalId: string;
      resolvedValues: Record<string, RuleValue>;
    }> = [];
    let shapesWithData = 0;

    for (const sid of assignedShapeIds) {
      const node = shapeMap.get(sid);
      const ref = linkedRefs.get(sid);
      if (!node?.attrs || !ref) continue;
      const values = fetched.valuesByShape[sid];
      const shapeRules = rulesForKind(group, ref.resourceType, kinds).filter(
        (rule) => !(rule.propertyBinding ?? []).some((b) => b.relationType === "reverse_direct")
      );

      // Shown to the user: each binding's value under its property name (first binding wins).
      const resolved: Record<string, RuleValue> = {};
      for (const rule of shapeRules) {
        for (const binding of rule.propertyBinding ?? []) {
          const value = normalizeRuleValue(bindingValueFor(binding, values));
          if (value !== undefined && !(binding.property in resolved)) {
            resolved[binding.property] = value;
          }
        }
      }
      if (Object.keys(resolved).length === 0) continue;
      shapesWithData += 1;

      let matchedRuleName = "";
      for (const [index, rule] of shapeRules.entries()) {
        const names = rulePropertyNames(rule);
        const built = buildRuleContext(rule, values, names);
        if (built.missing.length > 0) continue;
        if (ruleFires(rule, built.context, names)) {
          matchedRuleName = rule.name || `Rule ${index + 1}`;
          break;
        }
      }

      const name = resolveShapeMatchDisplayName(node.attrs, sid);
      if (matchedRuleName) {
        expressionMatches.push({
          name,
          externalId: ref.externalId,
          matchedRule: matchedRuleName,
          resolvedValues: resolved,
        });
      } else {
        unmatchedWithData.push({ name, externalId: ref.externalId, resolvedValues: resolved });
      }
    }

    const deduped = new Map<string, RuleGroupShapeMatch>();
    for (const m of expressionMatches) {
      if (!deduped.has(m.name)) deduped.set(m.name, m);
    }

    let normalizedMatchCount = 0;
    if (expressionMatches.length === 0 && unmatchedWithData.length > 0) {
      const normalized = runFormatNormalizationPass(rules, unmatchedWithData);
      normalizedMatchCount = normalized.length;
      for (const m of normalized) {
        if (!deduped.has(m.name)) deduped.set(m.name, m);
      }
    }

    const issues =
      shapesWithData < assignedShapeIds.length ? await groupBindingIssues(sdk, group, kinds) : [];
    return {
      ok: true,
      data: {
        groupName: group.name,
        enabled: group.enabled !== false,
        ruleNames,
        expressionMatchCount: expressionMatches.length,
        normalizedMatchCount,
        matches: Array.from(deduped.values()).sort((a, b) => a.name.localeCompare(b.name)),
        shapesAssigned: assignedShapeIds.length,
        shapesWithData,
        ...(issues.length > 0 ? { bindingIssues: issues } : {}),
      },
    };
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    return { ok: false, text: `Error evaluating rule group "${ruleGroupName}": ${msg}` };
  }
}

function evalRelationRuleOnInstances(
  rule: Rule<RuleOutput>,
  relBinding: PropertyBinding,
  instances: Array<{ properties?: Record<string, unknown> }>
): { fired: boolean; relationCount?: number; resolved: Record<string, RuleValue> } {
  const filterBindings = relBinding.relationFilterBindings ?? [];
  const filteredInstances =
    filterBindings.length > 0 && instances.length > 0
      ? instances.filter((inst) =>
          filterBindings.every((fb) => {
            const val = inst.properties?.[fb.property];
            return val !== undefined && val !== null;
          })
        )
      : instances;

  const expression = rule.expression ?? "";
  const aggValues: Record<string, number | boolean> = {};
  for (const [fn, suffix] of Object.entries(RELATION_AGG_SUFFIX_MAP)) {
    const contextKey = `${relBinding.property}${suffix}`;
    if (!expression.includes(contextKey)) continue;
    const isFilterAggFn = fn === "ANY" || fn === "ALL" || fn === "NONE";
    const agg = computeRelationAggregation(
      filteredInstances as import("@/Blueprint/utils/relation-query").DmsInstance[],
      {
        function: fn as "COUNT" | "ANY" | "ALL" | "NONE" | "MIN" | "MAX",
        ...(isFilterAggFn && relBinding.relationFilterCondition
          ? { condition: relBinding.relationFilterCondition }
          : {}),
      },
      relBinding.property
    );
    Object.assign(aggValues, agg.values);
  }

  const ctxKey = relationContextKeyForExpression(relBinding, expression);
  if (!ctxKey || !(ctxKey in aggValues)) {
    return { fired: false, resolved: {} };
  }

  const fired = ruleFires(rule, aggValues, rulePropertyNames(rule));
  const ctxVal = aggValues[ctxKey];
  const relationCount = typeof ctxVal === "number" && Number.isFinite(ctxVal) ? ctxVal : undefined;
  return { fired, relationCount, resolved: { ...aggValues } };
}

/**
 * On-demand relation rule group evaluation for reports: the same shapes and asset spaces as the
 * scalar evaluation, then reverse-direct relations and their aggregation context keys.
 */
export async function evaluateOneRelationRuleGroup(
  args: { ruleGroupName: string },
  blueprint: BlueprintDefinition,
  sdk: CogniteClient,
  liveOrnate?: OrnateExport,
  appSettings: AppSettings = getAppSettingsFromNode()
): Promise<EvaluateOneRuleGroupResult> {
  const ruleGroupName = String(args.ruleGroupName || "").trim();
  if (!ruleGroupName) return { ok: false, text: "ruleGroupName is required." };
  const candidates = groupsNamed(blueprint.ruleGroups, ruleGroupName).filter((g) =>
    isRelationRuleGroup(g)
  );
  if (candidates.length === 0) {
    return { ok: false, text: `No relation rule group named "${ruleGroupName}".` };
  }

  try {
    const prepared = await prepareGroupShapes(candidates, blueprint, sdk, liveOrnate, appSettings);
    if ("initializing" in prepared) return { ok: false, text: STILL_INITIALIZING };
    const { group, shapeMap, assignedShapeIds, linkedRefs } = prepared;
    const rules = group.rules ?? [];
    const ruleNames = rules.map((r, i) => r.name || `Rule ${i + 1}`);
    if (assignedShapeIds.length === 0) return emptyResult(group);

    const shapeAssetRef = new Map<string, { space: string; externalId: string }>();
    const batchByBinding = new Map<
      string,
      { binding: PropertyBinding; assetRefs: Array<{ space: string; externalId: string }> }
    >();
    for (const sid of assignedShapeIds) {
      const ref = linkedRefs.get(sid);
      if (ref?.resourceType !== "asset") continue;
      const assetRef = { space: ref.space, externalId: ref.externalId };
      shapeAssetRef.set(sid, assetRef);
      for (const rule of rules) {
        const relBinding = primaryRelationBindingForRule(rule);
        if (!relBinding?.relationView || !relBinding.relationLinkProperty) continue;
        const sig = relationBindingSignature(relBinding);
        if (!sig) continue;
        const existing = batchByBinding.get(sig);
        if (!existing) {
          batchByBinding.set(sig, { binding: relBinding, assetRefs: [assetRef] });
        } else if (
          !existing.assetRefs.some(
            (a) => a.externalId === assetRef.externalId && a.space === assetRef.space
          )
        ) {
          existing.assetRefs.push(assetRef);
        }
      }
    }

    const relationByDedupe = new Map<string, RelationQueryResult>();
    for (const { binding, assetRefs } of batchByBinding.values()) {
      if (!binding.relationView || !binding.relationLinkProperty) continue;
      const batch = await queryReverseRelationsBatch(
        sdk,
        assetRefs,
        binding.relationView,
        binding.relationLinkProperty
      );
      for (const ref of assetRefs) {
        relationByDedupe.set(
          relationFetchDedupeKey(ref, binding.relationView, binding.relationLinkProperty),
          batch.get(`${ref.space}/${ref.externalId}`) ?? { instances: [] }
        );
      }
    }

    const expressionMatches: RuleGroupShapeMatch[] = [];
    let shapesWithData = 0;
    for (const sid of assignedShapeIds) {
      const node = shapeMap.get(sid);
      const assetRef = shapeAssetRef.get(sid);
      if (!node?.attrs || !assetRef) continue;
      const name = resolveShapeMatchDisplayName(node.attrs, assetRef.externalId || sid);

      let match: RuleGroupShapeMatch | undefined;
      let hadRelationData = false;
      for (const [index, rule] of rules.entries()) {
        const relBinding = primaryRelationBindingForRule(rule);
        if (!relBinding?.relationView || !relBinding.relationLinkProperty) continue;
        const queryResult = relationByDedupe.get(
          relationFetchDedupeKey(assetRef, relBinding.relationView, relBinding.relationLinkProperty)
        );
        if (!queryResult || queryResult.error) continue;
        hadRelationData = true;
        const { fired, relationCount, resolved } = evalRelationRuleOnInstances(
          rule,
          relBinding,
          (queryResult.instances ?? []) as Array<{ properties?: Record<string, unknown> }>
        );
        if (fired) {
          match = {
            name,
            externalId: assetRef.externalId,
            matchedRule: rule.name || `Rule ${index + 1}`,
            resolvedValues: resolved,
            ...(rule.output?.fill ? { fill: rule.output.fill } : {}),
            ...(relationCount != null ? { relationCount } : {}),
          };
          break;
        }
      }
      if (hadRelationData) shapesWithData += 1;
      if (match) expressionMatches.push(match);
    }

    const deduped = new Map<string, RuleGroupShapeMatch>();
    for (const m of expressionMatches) {
      if (!deduped.has(m.name)) deduped.set(m.name, m);
    }
    return {
      ok: true,
      data: {
        groupName: group.name,
        enabled: group.enabled !== false,
        ruleNames,
        expressionMatchCount: expressionMatches.length,
        normalizedMatchCount: 0,
        matches: Array.from(deduped.values()).sort((a, b) => a.name.localeCompare(b.name)),
        shapesAssigned: assignedShapeIds.length,
        shapesWithData,
      },
    };
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    return {
      ok: false,
      text: `Error evaluating relation rule group "${ruleGroupName}": ${msg}`,
    };
  }
}

function relationBindingSignature(binding: PropertyBinding): string | undefined {
  if (!binding.relationView || !binding.relationLinkProperty) return undefined;
  const v = binding.relationView;
  return `${v.space}/${v.externalId}/${v.version}|${binding.relationLinkProperty}`;
}
