import type { PreambleIntent, PreambleTargetHint } from "@/Blueprint/agent/blueprintAgentIntent";
import type { BlueprintActionPreviewSpec } from "@/Blueprint/agent/blueprintAgentTypes";
import { handleGetBlueprintTimeseriesValues } from "@/Blueprint/agent/timeseriesValuesTool";
import {
  APP_SETTINGS_VIEW_KEYS,
  getAppSettingsFromNode,
  getResourceViewFromAppSettings,
  resolvedAppView,
} from "@/Blueprint/service/app-settings.service";
import type { AppSettings } from "@/Blueprint/service/app-settings.service";
import { resolveRuleGraphBlueprint } from "@/Blueprint/state";
import type {
  BlueprintComment,
  BlueprintDefinition,
  PropertyBinding,
  Rule,
  RuleBundle,
  RuleGroup,
  RuleOutput,
} from "@/Blueprint/typings";
import { flattenCommentThreadForSummarize } from "@/Blueprint/utils/commentThreadSummarize";
import { normalizeRuleBundle } from "@/Blueprint/utils/normalize-rule-bundle";
import { isRelationRuleGroup, ruleHasRelationBinding } from "@/Blueprint/utils/relation-rule-parse";
import { isRuleGroupEffectivelyOff } from "@/Blueprint/utils/rule-toggle-utils";
import {
  categorizeViewProperty,
  isRuleSelectableViewProperty,
} from "@/Blueprint/utils/view-property-category";
import { getLimits } from "@/app-config";
import { getCustomerVocabulary } from "@/config/loadCustomerConfig";
import type { ToolExecutionResult } from "@/services/atlas-agent/toolHandlers";
import { loadBindingViewIndex } from "@/utils/cdf/data-sources/catalog";
import {
  type BindingViewIndex,
  type RuleValue,
  bindingIssues,
  canonicalBinding,
} from "@/utils/cdf/data-sources/resolve-binding";

export { handleGetBlueprintTimeseriesValues };
import { BLUEPRINT_SPACE } from "@/utils/cdf/blueprint-views";
import { encodeTabularRows, simplifyViewPropertyType } from "./agentCompactFormat";
import {
  getBlueprintReportEquipmentRiskSlot,
  getBlueprintReportEquipmentRiskSlots,
  matchBlueprintReportEquipmentRiskSlot,
} from "./blueprintReportConfig";
import {
  blueprintCanvasResourceAllowLists,
  resolveShapeMatchDisplayName,
} from "./canvasShapeScope";
import { buildTerminologyPreambleLines } from "./customerVocabulary";
import {
  LIST_RESULT_CAPS,
  type ListTruncationMeta,
  applyListCap,
  buildListTruncationMeta,
} from "./listTruncation";
import {
  type AssetAlertingShapeRow,
  type TimeseriesAlertingShapeRow,
  appendAssetAlertingRow,
  appendTimeseriesAlertingRow,
  capReportAlertingShapeBuckets,
  convertToAlertingRules,
  reportSegmentResourceType,
} from "./reportAlertingShapes";
import {
  type DisabledGroupEvalPayload,
  mergeDisabledGroupEvalIntoAlertingShapes,
} from "./reportDisabledMerge";

type BindingTupleRef = Pick<PropertyBinding, "space" | "view" | "version" | "property">;
import { isAlertingFill } from "@/Blueprint/utils/fill-alert";
import { type OrnateExport, flattenOrnateExport } from "@/ornate/ornate";
import { retrieveAssets, retrieveTimeSeries } from "@/utils/cdf/cdm-helpers";
import { runWithPool } from "@/utils/cdf/dms-concurrency";
import type { CogniteClient } from "@cognite/sdk";
import chroma from "chroma-js";
import {
  applyResolvedValueFilter,
  evaluateOneRelationRuleGroup,
  evaluateOneRuleGroup,
  filterRuleGroupMatchesByAssetScope,
  ruleLabelMatchesValue,
  sortAndCapRuleGroupMatches,
} from "./ruleGroupEvaluation";

type EvalRow = {
  shapeKey: string;
  output: RuleOutput[];
  errors: string[];
};

/** Max open comment root rows in report payload (token budget). */
const REPORT_COMMENT_THREADS_CAP = 30;

const REPORT_ASSIGN_TARGETS = [
  "all_asset_shapes",
  "all_timeseries_shapes",
  "all",
  "specific",
] as const;
type ReportAssignTarget = (typeof REPORT_ASSIGN_TARGETS)[number];

function parseCreateRuleGroupAssignTarget(v: unknown): ReportAssignTarget | undefined {
  if (typeof v !== "string" || !v.trim()) return undefined;
  const t = v.trim();
  return REPORT_ASSIGN_TARGETS.includes(t as ReportAssignTarget)
    ? (t as ReportAssignTarget)
    : undefined;
}

/** The externalIds a "specific" assign target names (trimmed, de-duplicated). */
function parseAssignResourceExternalIds(v: unknown): string[] {
  if (!Array.isArray(v)) return [];
  return [...new Set(v.map((x) => String(x ?? "").trim()).filter(Boolean))];
}

type DisplayNameRetrieveFn = (
  sdk: CogniteClient,
  externalIds: string[],
  space: string,
  view: { space: string; externalId: string; version: string }
) => Promise<Array<{ externalId?: string | null; name?: string | null }>>;

async function fetchDisplayNames(
  sdk: CogniteClient,
  refsByKey: Map<string, { externalId: string; space: string }>,
  view: { space: string; externalId: string; version: string },
  retrieveFn: DisplayNameRetrieveFn
): Promise<Map<string, string>> {
  const map = new Map<string, string>();
  const bySpace = new Map<string, string[]>();
  for (const { externalId, space } of refsByKey.values()) {
    const list = bySpace.get(space) ?? [];
    list.push(externalId);
    bySpace.set(space, list);
  }
  for (const [space, externalIds] of bySpace) {
    const unique = [...new Set(externalIds.filter(Boolean))];
    for (let i = 0; i < unique.length; i += getLimits().resourceRetrieveChunk) {
      const chunk = unique.slice(i, i + getLimits().resourceRetrieveChunk);
      try {
        const instances = await retrieveFn(sdk, chunk, space, view);
        for (const row of instances) {
          const id = row.externalId != null ? String(row.externalId) : "";
          const label = row.name != null ? String(row.name).trim() : "";
          if (id && label) map.set(id, label);
        }
      } catch {
        await Promise.allSettled(
          chunk.map(async (externalId) => {
            try {
              const instances = await retrieveFn(sdk, [externalId], space, view);
              const row = instances[0];
              const id = row?.externalId != null ? String(row.externalId) : "";
              const label = row?.name != null ? String(row.name).trim() : "";
              if (id && label) map.set(externalId, label);
            } catch {
              /* skip */
            }
          })
        );
      }
    }
  }
  return map;
}

function findGroupByName(groups: RuleGroup[] | undefined, name: string): RuleGroup | undefined {
  const t = name.trim();
  if (!t || !groups?.length) return undefined;
  const exact = groups.find((g) => g.name === t || g.name.trim().toLowerCase() === t.toLowerCase());
  if (exact) return exact;
  const lower = t.toLowerCase();
  const partial = groups.filter(
    (g) => g.name.toLowerCase().includes(lower) || lower.includes(g.name.trim().toLowerCase())
  );
  return partial.length === 1 ? partial[0] : undefined;
}

/** Compact exact-name list for preamble — avoids server listviews/searchinstances for discovery. */
export function formatRuleGroupCatalogLine(groups: RuleGroup[]): string {
  const names = [...groups].map((g) => g.name).sort((a, b) => a.localeCompare(b));
  if (names.length === 0)
    return "Rule group catalog — copy exact name into evaluate_rule_group: (none)";
  return `Rule group catalog — copy exact name into evaluate_rule_group: ${names.map((n) => `"${n}"`).join(", ")}`;
}

function findBundleByName(bundles: RuleBundle[] | undefined, name: string): RuleBundle | undefined {
  const t = name.trim();
  return bundles?.find((b) => b.name === t || b.name.trim().toLowerCase() === t.toLowerCase());
}

function shapeIdFromOrnateNode(n: { attrs?: Record<string, unknown> }): string | undefined {
  const id = n.attrs?.id;
  return typeof id === "string" && id.length > 0 ? id : undefined;
}

export function blueprintCanvasShapeStats(blueprint: BlueprintDefinition | undefined): {
  total: number;
  withAsset: number;
  withTimeseries: number;
  shapeIds: string[];
} {
  if (!blueprint?.ornateShapes) {
    return { total: 0, withAsset: 0, withTimeseries: 0, shapeIds: [] };
  }
  const flat = flattenOrnateExport(blueprint.ornateShapes);
  let withAsset = 0;
  let withTimeseries = 0;
  const shapeIds: string[] = [];
  for (const n of flat) {
    const sid = shapeIdFromOrnateNode(n);
    if (!sid) continue;
    shapeIds.push(sid);
    const a = n.attrs?.coreAssetExternalId;
    const ts = n.attrs?.coreTimeseriesExternalId;
    if (a) withAsset += 1;
    if (ts) withTimeseries += 1;
  }
  return { total: shapeIds.length, withAsset, withTimeseries, shapeIds };
}

export { blueprintCanvasResourceAllowLists } from "./canvasShapeScope";

function assignmentCountForGroup(
  blueprint: BlueprintDefinition | undefined,
  groupId: string
): number {
  const map = blueprint?.shapeRuleGroups || {};
  let n = 0;
  for (const ids of Object.values(map)) {
    if (ids?.includes(groupId)) n += 1;
  }
  return n;
}

function bindingTupleKey(ref: BindingTupleRef): string {
  return `${ref.space}\0${ref.view}\0${ref.version}\0${ref.property}`;
}

/** Tuples (space, view, version, property) already present on at least one rule in the blueprint. */
export function existingBindingTupleKeys(blueprint: BlueprintDefinition | undefined): Set<string> {
  const s = new Set<string>();
  for (const g of blueprint?.ruleGroups || []) {
    for (const r of g.rules || []) {
      for (const b of r.propertyBinding || []) {
        s.add(bindingTupleKey(b));
      }
    }
  }
  return s;
}

/** One line per unique binding for agent preamble / catalog. When `viewExternalId` is set, only bindings for that view. */
export function verbatimBindingCatalogLines(
  blueprint: BlueprintDefinition | undefined,
  viewExternalId?: string
): string[] {
  if (!blueprint?.ruleGroups?.length) return [];
  const filterView = viewExternalId?.trim();
  const seenSig = new Set<string>();
  const out: string[] = [];
  for (const g of blueprint.ruleGroups) {
    for (const r of g.rules || []) {
      for (const b of r.propertyBinding || []) {
        if (filterView && b.view !== filterView) continue;
        const sig = `${b.space}\0${b.view}\0${b.version}\0${b.property}\0${b.extractor}\0${b.subExtractor ?? ""}`;
        if (seenSig.has(sig)) continue;
        seenSig.add(sig);
        const relationSuffix =
          b.relationType === "reverse_direct" && b.relationView && b.relationLinkProperty
            ? ` [relation: ${b.relationView.space}/${b.relationView.externalId}/${b.relationView.version} via ${b.relationLinkProperty}]`
            : "";
        out.push(
          `  ${b.space} / ${b.view} / ${b.version} → property=${b.property} (extractor=${b.extractor}${
            b.subExtractor != null ? `, subExtractor=${b.subExtractor}` : ""
          })${relationSuffix}`
        );
      }
    }
  }
  return out;
}

type RelationBindingFields = {
  relationType?: unknown;
  relationLinkProperty?: unknown;
  relationView?: unknown;
};

function isRelationRuleItem(r: Record<string, unknown>, pb: RelationBindingFields): boolean {
  if (pb.relationType === "reverse_direct") return true;
  const linkProp = String(r.relationLinkProperty ?? pb.relationLinkProperty ?? "").trim();
  const relationView = r.relationView ?? pb.relationView;
  return linkProp.length > 0 && relationView != null && typeof relationView === "object";
}

function validateCreateRuleGroupRules(
  inputRules: Record<string, unknown>[],
  blueprint: BlueprintDefinition,
  viewIndex?: BindingViewIndex
): { error: ToolExecutionResult } | { novelWarnings: string[]; rules: Record<string, unknown>[] } {
  const knownTuples = existingBindingTupleKeys(blueprint);
  const novelWarnings: string[] = [];
  const rules = [...inputRules];
  for (let i = 0; i < rules.length; i += 1) {
    const r = rules[i];
    const pb = r.propertyBinding;
    if (pb == null || typeof pb !== "object" || Array.isArray(pb)) {
      return {
        error: {
          ok: false,
          text: `Rule ${i + 1}: propertyBinding must be a single object with space, view, version, property, extractor.`,
        },
      };
    }
    const o = pb as Record<string, unknown>;
    const isRelation = isRelationRuleItem(r, o);
    const property = String(o.property ?? "").trim();
    const relationLinkProperty = String(
      r.relationLinkProperty ?? o.relationLinkProperty ?? ""
    ).trim();
    if (isRelation) {
      if (!property) {
        return {
          error: {
            ok: false,
            text: `Rule ${i + 1}: relation rule requires a non-empty propertyBinding.property (base name, e.g. workOrders).`,
          },
        };
      }
      if (!relationLinkProperty) {
        return {
          error: {
            ok: false,
            text: `Rule ${i + 1}: relation rule requires relationLinkProperty (link-back property on the relation view).`,
          },
        };
      }
      continue;
    }
    const space = String(o.space ?? "").trim();
    const view = String(o.view ?? "").trim();
    const version = String(o.version ?? "").trim();
    const extractor = String(o.extractor ?? "").trim();
    if (!space || !view || !version || !property || !extractor) {
      return {
        error: {
          ok: false,
          text: `Rule ${i + 1}: propertyBinding requires non-empty space, view, version, property, and extractor.`,
        },
      };
    }
    if (/\s/.test(property)) {
      return {
        error: {
          ok: false,
          text: `Rule ${i + 1}: property "${property}" contains whitespace — DMS identifiers are exact tokens from get_view_properties ("name" fields), not natural-language phrases. Call get_view_properties(space="${space}", externalId="${view}", version="${version}") and copy a valid name verbatim.`,
        },
      };
    }
    if (extractor === "METADATA") {
      const sub = o.subExtractor != null ? String(o.subExtractor).trim() : "";
      if (!sub) {
        return {
          error: {
            ok: false,
            text: `Rule ${i + 1}: when extractor is METADATA, subExtractor (metadata key) is required.`,
          },
        };
      }
    }
    let bound = { space, view, version, property, extractor } as PropertyBinding;
    if (viewIndex) {
      // Store the view that defines the property; refuse one no candidate view defines.
      const issue = bindingIssues({ propertyBinding: [bound] }, viewIndex)[0];
      if (issue) {
        return {
          error: {
            ok: false,
            text: `Rule ${i + 1}: ${issue.message}. Call get_view_properties for the view and use a property it lists.`,
          },
        };
      }
      const canonical = canonicalBinding(bound, viewIndex);
      if (canonical !== bound) {
        bound = canonical;
        rules[i] = { ...r, propertyBinding: { ...o, ...canonical } };
      }
    }
    const tupleKey = bindingTupleKey({
      space: bound.space,
      view: bound.view,
      version: bound.version,
      property: bound.property,
    });
    const isVirtualLatestValue = property === "latest_value";
    if (!knownTuples.has(tupleKey) && !isVirtualLatestValue) {
      novelWarnings.push(
        `Rule ${i + 1}: binding ${space}/${view}/${version} property="${property}" does not appear on any existing rule — you must have called get_view_properties for that view and confirmed this property name matches a JSON "name" exactly before the user confirms this preview.`
      );
    }
  }
  return { novelWarnings, rules };
}

function previewSpec(
  actionType: BlueprintActionPreviewSpec["actionType"],
  summary: string,
  preview: unknown,
  pendingAction: unknown
): BlueprintActionPreviewSpec {
  return {
    type: "blueprintActionPreview",
    actionType,
    summary,
    preview,
    pendingAction,
  };
}

export function getBlueprintContextData(
  blueprint: BlueprintDefinition | undefined,
  evaluation: EvalRow[] | undefined
) {
  if (!blueprint) return null;
  const stats = blueprintCanvasShapeStats(blueprint);
  const ruleGroups = blueprint.ruleGroups || [];
  const ruleBundles = blueprint.ruleBundles || [];
  const inBundle = new Set<string>();
  for (const b of ruleBundles) {
    for (const id of b.ruleGroupIds || []) {
      inBundle.add(id);
    }
  }

  const bundleBlocks = ruleBundles.map((b) => ({
    id: b.id,
    name: b.name,
    enabled: b.enabled !== false,
    bulkApply: b.bulkApply === true,
    memberGroupIds: b.ruleGroupIds || [],
    memberGroupNames: (b.ruleGroupIds || [])
      .map((id) => ruleGroups.find((g) => g.id === id)?.name)
      .filter(Boolean),
  }));

  const ungrouped = ruleGroups.filter((g) => !inBundle.has(g.id)).map((g) => g.name);

  const groupDetail = ruleGroups.map((g) => {
    const bundlesContaining = ruleBundles.filter((b) => (b.ruleGroupIds || []).includes(g.id));
    return {
      id: g.id,
      name: g.name,
      enabled: g.enabled !== false,
      bundleNames: bundlesContaining.map((b) => b.name),
      shapesAssigned: assignmentCountForGroup(blueprint, g.id),
      rules: (g.rules || []).map((r) => ({
        id: r.id,
        expression: r.expression,
        fill: r.output?.fill,
        stroke: r.output?.stroke,
        strokeWidth: r.output?.strokeWidth,
        text: r.output?.text,
        propertyBinding: r.propertyBinding,
      })),
    };
  });

  return {
    blueprintName: blueprint.name,
    shapeCount: stats.total,
    shapesWithAssets: stats.withAsset,
    shapesWithTimeseries: stats.withTimeseries,
    ruleBundles: bundleBlocks,
    ungroupedRuleGroupNames: ungrouped,
    ruleGroups: groupDetail,
    latestEvaluationShapeCount: evaluation?.length ?? 0,
  };
}

export function handleGetBlueprintContext(
  blueprint: BlueprintDefinition | undefined,
  evaluation: EvalRow[] | undefined,
  _appDmConfig: AppSettings
): ToolExecutionResult {
  const payload = getBlueprintContextData(blueprint, evaluation);
  if (!payload) {
    return { ok: false, text: "No blueprint loaded." };
  }
  return {
    ok: true,
    text: JSON.stringify(payload),
  };
}

function effectiveDisplayFill(outputs: RuleOutput[]): string | undefined {
  let fill: string | undefined;
  for (const o of outputs) {
    if (o.fill) fill = o.fill;
  }
  return fill;
}

function normalizeFillForMatch(fill: string | undefined): string {
  if (!fill) return "";
  try {
    return chroma(fill).hex().toLowerCase();
  } catch {
    return fill.trim().toLowerCase();
  }
}

function findMatchingRuleForSegment(
  segment: RuleOutput,
  group: RuleGroup | undefined
): Rule<RuleOutput> | undefined {
  if (!group?.rules?.length) return undefined;
  if (segment.expression) {
    const byExpr = group.rules.find((r) => r.expression === segment.expression);
    if (byExpr) return byExpr;
  }
  const t = normalizeFillForMatch(segment.fill);
  if (t) {
    const byFill = group.rules.find((r) => normalizeFillForMatch(r.output?.fill) === t);
    if (byFill) return byFill;
  }
  if (isRelationRuleGroup(group)) {
    return group.rules.find(ruleHasRelationBinding) ?? group.rules[0];
  }
  return undefined;
}

function segmentQualifiesAsRelationAlert(
  segment: RuleOutput,
  group: RuleGroup | undefined
): boolean {
  if (!segment?.id || !group || !isRelationRuleGroup(group)) return false;
  if (segment.relationCount != null || segment.relationError) return true;
  return Boolean(segment.expression && !segment.fill && !segment.gradient);
}

function evaluationHasFiredRelationGroup(
  evaluation: EvalRow[] | undefined,
  groupId: string,
  groups: RuleGroup[]
): boolean {
  const group = groups.find((g) => g.id === groupId);
  if (!group || !isRelationRuleGroup(group)) return false;
  return (evaluation ?? []).some((row) =>
    row.output.some((seg) => seg.id === groupId && segmentQualifiesAsRelationAlert(seg, group))
  );
}

function effectiveFillForReportSegment(
  segment: RuleOutput,
  group: RuleGroup | undefined,
  rule: Rule<RuleOutput> | undefined
): string | undefined {
  if (segment.fill) return segment.fill;
  if (segment.gradient) return undefined;
  if (group && isRelationRuleGroup(group)) {
    return rule?.output?.fill ?? group.rules?.find(ruleHasRelationBinding)?.output?.fill;
  }
  return undefined;
}

function labelForOutput(outputs: RuleOutput[], groups: RuleGroup[]): string {
  for (let i = outputs.length - 1; i >= 0; i -= 1) {
    const o = outputs[i];
    if (o.expression && o.fill) {
      const gid = o.id;
      const gname = groups.find((g) => g.id === gid)?.name;
      return gname ? `${gname} (${o.expression})` : String(o.expression);
    }
  }
  return "unknown";
}

export type RuleEvaluationSummary = {
  byFill: Record<string, { count: number; alerting: boolean; triggeredBy: string[] }>;
  byRuleGroup?: Record<string, { alerting: number; other: number; total: number }>;
  unevaluatedShapeCount?: number;
  note?: string;
};

export function getRuleEvaluationSummary(
  blueprint: BlueprintDefinition | undefined,
  evaluation: EvalRow[] | undefined
): RuleEvaluationSummary {
  if (!evaluation?.length) {
    return { byFill: {}, note: "No evaluation data yet." };
  }
  const groups = blueprint?.ruleGroups || [];
  const groupById = new Map(groups.map((g) => [g.id, g]));
  const byFill: Record<
    string,
    {
      count: number;
      alerting: boolean;
      triggeredBy: string[];
    }
  > = {};

  const byRuleGroup: Record<string, { alerting: number; other: number; total: number }> = {};

  const bumpRuleGroup = (groupName: string, alerting: boolean) => {
    if (!byRuleGroup[groupName]) {
      byRuleGroup[groupName] = { alerting: 0, other: 0, total: 0 };
    }
    if (alerting) byRuleGroup[groupName].alerting += 1;
    else byRuleGroup[groupName].other += 1;
    byRuleGroup[groupName].total += 1;
  };

  for (const row of evaluation) {
    const fill = effectiveDisplayFill(row.output) || "(no fill)";
    const label = labelForOutput(row.output, groups);
    const rowAlerting = isAlertingFill(fill === "(no fill)" ? undefined : fill);

    if (!byFill[fill]) {
      byFill[fill] = {
        count: 0,
        alerting: rowAlerting,
        triggeredBy: [],
      };
    }
    byFill[fill].count += 1;
    byFill[fill].alerting = byFill[fill].alerting || rowAlerting;
    if (!byFill[fill].triggeredBy.includes(label)) {
      byFill[fill].triggeredBy.push(label);
    }

    const assignedIds = blueprint?.shapeRuleGroups?.[row.shapeKey] ?? [];
    for (const gid of assignedIds) {
      const g = groupById.get(gid);
      if (!g?.name) continue;
      bumpRuleGroup(g.name, rowAlerting);
    }
  }

  const allIds = new Set(evaluation.map((e) => e.shapeKey));
  const stats = blueprintCanvasShapeStats(blueprint);
  const unevaluatedShapeCount = stats.shapeIds.filter((id) => !allIds.has(id)).length;

  return { byFill, byRuleGroup, unevaluatedShapeCount };
}

export async function handleGetViewProperties(
  args: Record<string, unknown>,
  sdk: CogniteClient
): Promise<ToolExecutionResult> {
  const space = String(args.space || "").trim();
  const externalId = String(args.externalId || "").trim();
  const version = String(args.version || "").trim();
  if (!space || !externalId || !version) {
    return { ok: false, text: "space, externalId, and version are required." };
  }
  try {
    const res = await sdk.views.retrieve([{ space, externalId, version }], {
      includeInheritedProperties: true,
    });
    const view = res.items?.[0];
    const props = view?.properties || {};
    const list = Object.entries(props)
      .filter(([, def]) => isRuleSelectableViewProperty(categorizeViewProperty(def)))
      .map(([nameKey, def]) => ({
        name: nameKey,
        typeKind: simplifyViewPropertyType(def),
      }));
    const header =
      "Each name is the exact DMS property identifier — use verbatim in propertyBinding.property or query_canvas_asset_properties.properties.\n\n";
    const isTimeseriesView = externalId.toLowerCase().includes("timeseries");
    const syntheticNote = isTimeseriesView
      ? "Synthetic rule variable (not a DMS property): latest_value — bind with extractor CURRENT_VALUE for the most recent datapoint reading. Do NOT use name/externalId for numeric threshold rules.\n\n"
      : "";
    const table = encodeTabularRows(list, ["name", "typeKind"]);
    return {
      ok: true,
      text: `${header}${syntheticNote}\`\`\`toon\n${table}\n\`\`\``,
    };
  } catch (e) {
    return {
      ok: false,
      text: `views.retrieve failed: ${e instanceof Error ? e.message : String(e)}`,
    };
  }
}

/** Definitions behind the scalar bindings of a create_rule_group call (undefined without a client). */
async function bindingIndexForRules(
  sdk: CogniteClient | undefined,
  rules: unknown
): Promise<BindingViewIndex | undefined> {
  if (!sdk || !Array.isArray(rules)) return undefined;
  const bindings = (rules as Array<Record<string, unknown> | undefined>)
    .map((r) => r?.propertyBinding)
    .filter(
      (pb): pb is PropertyBinding => pb != null && typeof pb === "object" && !Array.isArray(pb)
    )
    .filter((pb) => !isRelationRuleItem({}, pb));
  try {
    return await loadBindingViewIndex(sdk, bindings);
  } catch {
    return undefined;
  }
}

export function handleCreateRuleGroup(
  args: Record<string, unknown>,
  blueprint: BlueprintDefinition | undefined,
  viewIndex?: BindingViewIndex
): ToolExecutionResult {
  if (!blueprint) return { ok: false, text: "No blueprint loaded." };
  const name = String(args.name || "").trim();
  const bundleName = args.bundleName != null ? String(args.bundleName).trim() : "";
  const rules = args.rules as unknown;
  if (!name) return { ok: false, text: "name is required." };
  if (!Array.isArray(rules) || rules.length === 0) {
    return { ok: false, text: "rules must be a non-empty array." };
  }
  const validation = validateCreateRuleGroupRules(
    rules as Record<string, unknown>[],
    blueprint,
    viewIndex
  );
  if ("error" in validation) {
    return validation.error;
  }
  const rulesArr = validation.rules;
  if (bundleName) {
    const b = findBundleByName(blueprint.ruleBundles, bundleName);
    if (!b) return { ok: false, text: `Bundle "${bundleName}" not found on this blueprint.` };
  }
  const parsedTarget = parseCreateRuleGroupAssignTarget(args.assignTarget);
  const assignResourceExternalIds = parseAssignResourceExternalIds(args.assignResourceExternalIds);
  // "specific" without resources can't be a scope (no tags means all): leave the choice to the user.
  const assignTarget =
    parsedTarget === "specific" && assignResourceExternalIds.length === 0
      ? undefined
      : parsedTarget;
  const specificIds = assignTarget === "specific" ? assignResourceExternalIds : [];

  const previewRows = rulesArr.map((r, i) => ({
    index: i + 1,
    name: r.name != null ? String(r.name) : undefined,
    expression: String(r.expression ?? ""),
    fill: String(r.fill ?? ""),
    stroke: r.stroke != null ? String(r.stroke) : undefined,
    text: r.text != null ? String(r.text) : undefined,
    propertyBinding: r.propertyBinding,
    ...(r.relationView != null ? { relationView: r.relationView } : {}),
    ...(r.relationLinkProperty != null
      ? { relationLinkProperty: String(r.relationLinkProperty) }
      : {}),
    ...(r.relationFilterCondition != null
      ? { relationFilterCondition: String(r.relationFilterCondition) }
      : {}),
  }));

  const spec = previewSpec(
    "createRuleGroup",
    `Create rule group "${name}" with ${previewRows.length} rule(s)`,
    {
      name,
      bundleName: bundleName || undefined,
      rows: previewRows,
      assignTarget,
      ...(specificIds.length > 0 ? { assignResourceExternalIds: specificIds } : {}),
    },
    {
      kind: "createRuleGroup",
      name,
      bundleName: bundleName || undefined,
      rules: rulesArr,
      ...(assignTarget ? { assignTarget } : {}),
      ...(specificIds.length > 0 ? { assignResourceExternalIds: specificIds } : {}),
    }
  );

  let textOut = spec.summary;
  if (validation.novelWarnings.length > 0) {
    textOut += `\n\nBinding verification (new vs existing blueprint rules):\n${validation.novelWarnings.join("\n")}`;
  }

  return {
    ok: true,
    text: textOut,
    data: [spec],
  };
}

type ReportCommentThreadRow = {
  resource: string;
  threadText: string;
  rootCreatedAt: string;
  replyCount: number;
};

function segmentCriticalOrWarning(seg: Record<string, unknown>): boolean {
  if (isAlertingFill(seg.fill as string | undefined)) return true;
  const slotId = matchBlueprintReportEquipmentRiskSlot(seg.ruleGroupName as string | undefined);
  const slot = getBlueprintReportEquipmentRiskSlot(slotId);
  if (!slot) return false;
  const rn = String(seg.ruleName || "")
    .trim()
    .toLowerCase();
  if (!rn) return false;
  if (slot.criticalRuleNames.some((n) => n.toLowerCase() === rn)) return true;
  if (slot.warningRuleNames.some((n) => n.toLowerCase() === rn)) return true;
  return false;
}

function buildEquipmentRiskSummary(
  rows: Array<{ asset: string; segments: Array<Record<string, unknown>> }>
): Record<string, { equipment: string[] }> {
  const slots = getBlueprintReportEquipmentRiskSlots();
  const bySlot = new Map<string, Set<string>>(slots.map((slot) => [slot.id, new Set<string>()]));
  for (const row of rows) {
    for (const seg of row.segments) {
      const slotId = matchBlueprintReportEquipmentRiskSlot(seg.ruleGroupName as string | undefined);
      if (slotId == null) continue;
      if (!segmentCriticalOrWarning(seg)) continue;
      bySlot.get(slotId)?.add(row.asset);
    }
  }
  const out: Record<string, { equipment: string[] }> = {};
  for (const slot of slots) {
    out[slot.sectionLabel] = {
      equipment: [...(bySlot.get(slot.id) ?? [])].sort((a, b) => a.localeCompare(b)),
    };
  }
  return out;
}

function buildCommentThreadRows(
  getOpenComments: () => Map<string, BlueprintComment[]>,
  getResourceLabel: (shapeId: string) => string,
  shapeFilter?: (shapeId: string) => boolean
): ReportCommentThreadRow[] {
  const acc: Array<ReportCommentThreadRow & { sortKey: number }> = [];
  getOpenComments().forEach((comments, shapeId) => {
    if (shapeFilter && !shapeFilter(shapeId)) return;
    const resource = (getResourceLabel(shapeId) ?? "").trim() || "Unknown";
    const roots = comments.filter((c) => !c.parentCommentExternalId && !c.resolved);
    if (roots.length === 0) return;

    const repliesByParent = new Map<string, BlueprintComment[]>();
    for (const c of comments) {
      const pid = c.parentCommentExternalId;
      if (!pid) continue;
      const arr = repliesByParent.get(pid) ?? [];
      arr.push(c);
      repliesByParent.set(pid, arr);
    }

    for (const root of roots) {
      const createdAt =
        typeof root.createdAt === "string" ? root.createdAt : String(root.createdAt);
      const sortKey = new Date(createdAt).getTime();
      const replies = repliesByParent.get(root.externalId) ?? [];
      const threadText = flattenCommentThreadForSummarize([root], repliesByParent, resource);
      acc.push({
        sortKey: Number.isFinite(sortKey) ? sortKey : 0,
        resource,
        threadText,
        rootCreatedAt: createdAt,
        replyCount: replies.length,
      });
    }
  });
  acc.sort((a, b) => b.sortKey - a.sortKey);
  return acc.map(({ resource, threadText, rootCreatedAt, replyCount }) => ({
    resource,
    threadText,
    rootCreatedAt,
    replyCount,
  }));
}

function buildReportCommentThreads(
  getOpenRoots?: () => Map<string, BlueprintComment[]>,
  getResourceLabel?: (shapeId: string) => string
): {
  commentThreads: ReportCommentThreadRow[];
  commentThreadsTruncated: boolean;
  commentThreadsOmitted: number;
} & ListTruncationMeta {
  if (!getOpenRoots || !getResourceLabel) {
    return {
      commentThreads: [],
      commentThreadsTruncated: false,
      commentThreadsOmitted: 0,
      ...buildListTruncationMeta(0, 0, REPORT_COMMENT_THREADS_CAP),
    };
  }
  const rows = buildCommentThreadRows(getOpenRoots, getResourceLabel);
  const { items: sliced, ...threadMeta } = applyListCap(rows, REPORT_COMMENT_THREADS_CAP);
  const omitted = Math.max(0, threadMeta.totalCount - threadMeta.returnedCount);
  return {
    commentThreads: sliced,
    commentThreadsTruncated: threadMeta.truncated,
    commentThreadsOmitted: omitted,
    ...threadMeta,
  };
}

export async function handleGetBlueprintReportData(
  blueprint: BlueprintDefinition | undefined,
  evaluation: EvalRow[] | undefined,
  sdk: CogniteClient,
  reportCommentOpts?: {
    getOpenCommentRootsByShapeId?: () => Map<string, BlueprintComment[]>;
    getCommentResourceLabel?: (shapeId: string) => string;
  },
  liveOrnate?: OrnateExport,
  appSettings: AppSettings = getAppSettingsFromNode()
): Promise<ToolExecutionResult> {
  if (!blueprint) {
    return { ok: false, text: "No blueprint loaded." };
  }

  const flat = flattenOrnateExport(blueprint.ornateShapes);

  type InternalShapeRow = {
    shapeId: string;
    coreAssetExternalId?: string;
    coreAssetSpace?: string;
    coreTimeseriesExternalId?: string;
    coreTimeseriesSpace?: string;
    coreAssetName?: string;
    coreTimeseriesName?: string;
  };

  const internalShapes: InternalShapeRow[] = flat.flatMap((n) => {
    const shapeId = shapeIdFromOrnateNode(n);
    if (!shapeId) return [];
    return [
      {
        shapeId,
        coreAssetExternalId:
          n.attrs?.coreAssetExternalId != null ? String(n.attrs.coreAssetExternalId) : undefined,
        coreAssetSpace:
          n.attrs?.coreAssetSpace != null ? String(n.attrs.coreAssetSpace) : undefined,
        coreTimeseriesExternalId:
          n.attrs?.coreTimeseriesExternalId != null
            ? String(n.attrs.coreTimeseriesExternalId)
            : undefined,
        coreTimeseriesSpace:
          n.attrs?.coreTimeseriesSpace != null ? String(n.attrs.coreTimeseriesSpace) : undefined,
        coreAssetName: n.attrs?.coreAssetName != null ? String(n.attrs.coreAssetName) : undefined,
        coreTimeseriesName:
          n.attrs?.coreTimeseriesName != null ? String(n.attrs.coreTimeseriesName) : undefined,
      } satisfies InternalShapeRow,
    ];
  });

  const uniqueAssetCount = new Set(
    internalShapes
      .map((s) => s.coreAssetExternalId)
      .filter((x): x is string => Boolean(x && String(x).trim()))
  ).size;
  const uniqueTimeseriesCount = new Set(
    internalShapes
      .map((s) => s.coreTimeseriesExternalId)
      .filter((x): x is string => Boolean(x && String(x).trim()))
  ).size;

  const ruleGroups = blueprint.ruleGroups || [];
  const liveRuleGraph = resolveRuleGraphBlueprint(blueprint);
  const liveRuleGroups = liveRuleGraph?.ruleGroups ?? ruleGroups;
  const relationRuleGroupCount = liveRuleGroups.filter((g) => isRelationRuleGroup(g)).length;

  const stats = {
    uniqueAssetCount,
    uniqueTimeseriesCount,
    relationRuleGroupCount,
  };

  const tsViewForReport = resolvedAppView(appSettings, "Time Series");
  const assetViewForReport = resolvedAppView(appSettings, "Asset");

  const tsRefsForReport = new Map<string, { externalId: string; space: string }>();
  for (const s of internalShapes) {
    const ext = s.coreTimeseriesExternalId?.trim();
    if (!ext) continue;
    const space = s.coreTimeseriesSpace?.trim() || tsViewForReport.space;
    tsRefsForReport.set(`${space}\0${ext}`, { externalId: ext, space });
  }
  const assetRefsForReport = new Map<string, { externalId: string; space: string }>();
  for (const s of internalShapes) {
    const ext = s.coreAssetExternalId?.trim();
    if (!ext) continue;
    const space = s.coreAssetSpace?.trim() || assetViewForReport.space;
    assetRefsForReport.set(`${space}\0${ext}`, { externalId: ext, space });
  }

  const [tsNameByExternalId, assetNameByExternalId] = await Promise.all([
    fetchDisplayNames(sdk, tsRefsForReport, tsViewForReport, retrieveTimeSeries),
    fetchDisplayNames(sdk, assetRefsForReport, assetViewForReport, retrieveAssets),
  ]);

  const resolveTimeseriesName = (ext?: string, canvasName?: string): string | undefined => {
    const c = canvasName?.trim();
    if (c) return c;
    if (ext && tsNameByExternalId.has(ext)) return tsNameByExternalId.get(ext);
    return undefined;
  };

  const resolveAssetName = (ext?: string, canvasName?: string): string | undefined => {
    const c = canvasName?.trim();
    if (c) return c;
    if (ext && assetNameByExternalId.has(ext)) return assetNameByExternalId.get(ext);
    return undefined;
  };

  const resolveOperationalLabelForShape = (shapeKey: string): string => {
    const s = internalShapes.find((x) => x.shapeId === shapeKey);
    if (!s) return "Unknown";
    const assetN = resolveAssetName(s.coreAssetExternalId, s.coreAssetName);
    if (assetN) return assetN;
    const tsN = resolveTimeseriesName(s.coreTimeseriesExternalId, s.coreTimeseriesName);
    if (tsN) return tsN;
    return "Unknown";
  };

  const resolveTimeseriesLabelForShape = (shapeKey: string): string => {
    const s = internalShapes.find((x) => x.shapeId === shapeKey);
    if (!s) return "Unknown";
    const tsN = resolveTimeseriesName(s.coreTimeseriesExternalId, s.coreTimeseriesName);
    if (tsN) return tsN;
    const assetN = resolveAssetName(s.coreAssetExternalId, s.coreAssetName);
    if (assetN) return assetN;
    return "Unknown";
  };

  const assetAlertingShapes: AssetAlertingShapeRow[] = [];
  const timeseriesAlertingShapes: TimeseriesAlertingShapeRow[] = [];
  for (const row of evaluation || []) {
    // Relation rule segments have fill stripped by useRuleGroupEvaluation (badge overlay owns
    // canvas fill). Check for fired relation segments (have id + expression but no fill) so
    // the row is not dropped before we can reconstruct fill from rule.output.fill below.
    const displayFill = effectiveDisplayFill(row.output);
    const hasRelationSegment = row.output.some((seg) => {
      const group = liveRuleGroups.find((g) => g.id === seg.id);
      return segmentQualifiesAsRelationAlert(seg, group);
    });
    if (!displayFill && !hasRelationSegment) continue;

    const shape = internalShapes.find((x) => x.shapeId === row.shapeKey);

    for (const segment of row.output) {
      if (!segment?.id) continue;

      // Move group + rule lookups before the fill guard so relation segments can
      // fall back to rule.output.fill (fill is stripped from the segment by eval design).
      const group = liveRuleGroups.find((g) => g.id === segment.id);
      const rule = findMatchingRuleForSegment(segment, group);
      const effectiveFill = effectiveFillForReportSegment(segment, group, rule);

      if (!effectiveFill && !segment.gradient && segment.relationCount == null) continue;

      const resourceType = reportSegmentResourceType(shape, group, tsViewForReport);
      const label =
        resourceType === "timeseries"
          ? resolveTimeseriesLabelForShape(row.shapeKey)
          : resolveOperationalLabelForShape(row.shapeKey);
      const md = rule?.metadata;

      // Extract relation data if present
      const relationData = segment.relationError
        ? {
            relationError: segment.relationError,
          }
        : undefined;

      const segObj: Record<string, unknown> = {
        ruleGroupName: group?.name,
        ruleName: rule?.name,
        expression: segment.expression ?? rule?.expression,
        fill: effectiveFill,
        /** Full spreadsheet/DMS metadata so labels (e.g. severity, intent) are available for good vs adverse interpretation */
        metadata: md && Object.keys(md).length > 0 ? { ...md } : undefined,
        ...(relationData ? { relationData } : {}),
        ...(segment.relationCount != null ? { relationCount: segment.relationCount } : {}),
        ...(group && isRelationRuleGroup(group) ? { isRelationGroup: true } : {}),
      };

      if (resourceType === "timeseries") {
        appendTimeseriesAlertingRow(timeseriesAlertingShapes, label, segObj);
      } else {
        appendAssetAlertingRow(assetAlertingShapes, label, segObj);
      }
    }
  }

  // On-demand evaluation for disabled rule groups (directly disabled OR bundle-suppressed): a group
  // whose containing bundles are all off has g.enabled !== false but is still excluded from
  // latestRuleEvaluationAtom, exactly as evaluation decides it (isRuleGroupEffectivelyOff).
  const _reportRuleBundles = liveRuleGraph?.ruleBundles ?? blueprint.ruleBundles ?? [];
  const disabledGroups = liveRuleGroups.filter((g) =>
    isRuleGroupEffectivelyOff(g, _reportRuleBundles)
  );

  let disabledRelationGroupsSkipped: Array<{ name: string; reason: string }> = [];

  if (disabledGroups.length > 0) {
    const seenNames = new Set<string>();
    const uniqueDisabled = disabledGroups.filter((g) => {
      const key = g.name.trim().toLowerCase();
      if (seenNames.has(key)) return false;
      seenNames.add(key);
      return true;
    });

    const scalarDisabled = uniqueDisabled.filter((g) => !isRelationRuleGroup(g));
    const relationDisabled = uniqueDisabled.filter(
      (g) =>
        isRelationRuleGroup(g) && !evaluationHasFiredRelationGroup(evaluation, g.id, liveRuleGroups)
    );

    const disabledResults = await runWithPool(scalarDisabled, 3, (g) =>
      handleEvaluateRuleGroup({ ruleGroupName: g.name }, blueprint, sdk, liveOrnate, appSettings)
    );

    const relationDisabledResults = await runWithPool(relationDisabled, 3, (g) =>
      evaluateOneRelationRuleGroup(
        { ruleGroupName: g.name },
        { ...blueprint, ruleGroups: liveRuleGroups },
        sdk,
        liveOrnate,
        appSettings
      )
    );

    const mergeInput = scalarDisabled.map((group, di) => {
      const result = disabledResults[di];
      let parsed: DisabledGroupEvalPayload | undefined;
      if (result.ok && result.text) {
        try {
          parsed = JSON.parse(result.text) as DisabledGroupEvalPayload;
        } catch {
          parsed = undefined;
        }
      }
      return { group, ok: result.ok, text: result.text, parsed };
    });

    const merged = mergeDisabledGroupEvalIntoAlertingShapes(
      { assetAlertingShapes, timeseriesAlertingShapes },
      scalarDisabled,
      mergeInput,
      tsViewForReport
    );
    assetAlertingShapes.length = 0;
    assetAlertingShapes.push(...merged.assetAlertingShapes);
    timeseriesAlertingShapes.length = 0;
    timeseriesAlertingShapes.push(...merged.timeseriesAlertingShapes);

    const relationMergeInput = relationDisabled.map((group, di) => {
      const result = relationDisabledResults[di];
      return {
        group,
        ok: result.ok,
        text: result.ok ? "" : result.text,
        parsed: result.ok ? (result.data as DisabledGroupEvalPayload) : undefined,
      };
    });

    const relationMerged = mergeDisabledGroupEvalIntoAlertingShapes(
      { assetAlertingShapes, timeseriesAlertingShapes },
      relationDisabled,
      relationMergeInput,
      tsViewForReport
    );
    assetAlertingShapes.length = 0;
    assetAlertingShapes.push(...relationMerged.assetAlertingShapes);
    timeseriesAlertingShapes.length = 0;
    timeseriesAlertingShapes.push(...relationMerged.timeseriesAlertingShapes);

    if (relationMerged.disabledGroupsSkipped.length > 0) {
      disabledRelationGroupsSkipped = relationMerged.disabledGroupsSkipped;
    }
  }

  const capped = capReportAlertingShapeBuckets({
    assetAlertingShapes,
    timeseriesAlertingShapes,
  });
  const cappedAssetAlertingShapes = capped.assetAlertingShapes;
  const cappedTimeseriesAlertingShapes = capped.timeseriesAlertingShapes;
  const evaluationErrors = (evaluation ?? [])
    .filter((row) => row.errors?.length)
    .map((row) => ({
      asset: resolveOperationalLabelForShape(row.shapeKey),
      errors: row.errors,
    }));

  const equipmentRiskSummary = buildEquipmentRiskSummary(cappedAssetAlertingShapes);

  const alertingRules = convertToAlertingRules(
    cappedAssetAlertingShapes,
    cappedTimeseriesAlertingShapes
  );

  const relationAlertingRules = alertingRules.filter((r) => r.isRelationGroup === true);
  const alertingRelationRuleCount = relationAlertingRules.length;
  const alertingRelationRuleGroupCount = new Set(
    relationAlertingRules.map((r) => r.ruleGroupName).filter((n): n is string => Boolean(n?.trim()))
  ).size;
  const alertingTotalUniqueAssetsWithRelationAlerts = new Set(
    relationAlertingRules.flatMap((r) => r.assets ?? [])
  ).size;

  const alertingTotalUniqueAssets = new Set(cappedAssetAlertingShapes.map((r) => r.asset)).size;
  const alertingTotalUniqueTimeseries = new Set(
    cappedTimeseriesAlertingShapes.map((r) => r.timeseries)
  ).size;
  const alertingShapesTruncated = capped.assetMeta.truncated || capped.timeseriesMeta.truncated;

  const commentThreadBlock = buildReportCommentThreads(
    reportCommentOpts?.getOpenCommentRootsByShapeId,
    reportCommentOpts?.getCommentResourceLabel
  );

  const payload = {
    blueprintOverview: {
      stats,
    },
    equipmentRiskSummary,
    alertingRules,
    alertingRulesTotalCount: alertingRules.length,
    alertingRulesReturnedCount: alertingRules.length,
    alertingRulesTruncated: alertingShapesTruncated,
    alertingTotalUniqueAssets,
    alertingTotalUniqueTimeseries,
    alertingRelationRuleCount,
    alertingRelationRuleGroupCount,
    alertingTotalUniqueAssetsWithRelationAlerts,
    evaluationErrors,
    commentThreads: commentThreadBlock.commentThreads,
    commentThreadsTotalCount: commentThreadBlock.totalCount,
    commentThreadsReturnedCount: commentThreadBlock.returnedCount,
    commentThreadsTruncated: commentThreadBlock.truncated,
    ...(commentThreadBlock.cap != null ? { commentThreadsCap: commentThreadBlock.cap } : {}),
    ...(disabledRelationGroupsSkipped.length > 0 ? { disabledRelationGroupsSkipped } : {}),
    notes: {
      noAlertingShapes:
        cappedAssetAlertingShapes.length === 0 && cappedTimeseriesAlertingShapes.length === 0,
      noTimeseriesOnCanvas: uniqueTimeseriesCount === 0,
      timeseriesReportingHint:
        uniqueTimeseriesCount === 0 && capped.timeseriesMeta.totalCount === 0
          ? "No time-series-linked blueprint tags and no alertingRules entries with non-empty timeseries[]. Time-series limit rule groups on asset-only shapes should still appear in alertingRules when group bindings use the Time Series view — if timeseries[] stays empty across all rules, check assets[] on limit-themed rules."
          : capped.timeseriesMeta.totalCount > 0 && alertingTotalUniqueAssets >= 500
            ? "Many unique assets matched; scan alertingRules for entries with non-empty timeseries[] first for time-series limit themes."
            : undefined,
    },
  };

  return {
    ok: true,
    text: JSON.stringify(payload),
  };
}

function dominantEvalOccurrence(
  row: EvalRow | undefined,
  groups: RuleGroup[]
): {
  fill: string;
  alertingFill: boolean;
  matchedRule: string;
  ruleGroupName?: string;
} {
  if (!row?.output?.length) {
    return { fill: "", alertingFill: false, matchedRule: "", ruleGroupName: undefined };
  }
  const fill = effectiveDisplayFill(row.output) || "";
  const alertingFill = isAlertingFill(fill || undefined);
  for (let i = row.output.length - 1; i >= 0; i -= 1) {
    const segment = row.output[i];
    if (!segment?.fill && !segment?.expression) continue;
    const group = groups.find((g) => g.id === segment.id);
    const rule = findMatchingRuleForSegment(segment, group);
    const matchedRule = String(segment.expression ?? rule?.expression ?? "").trim();
    return {
      fill,
      alertingFill,
      matchedRule,
      ruleGroupName: group?.name,
    };
  }
  return { fill, alertingFill, matchedRule: "" };
}

function stripTrailingAlnumSuffix(name: string): string {
  return name.replace(/[A-Za-z0-9]+$/, "").trim();
}

function clusterByProximity(
  items: Array<{ id: string; x: number; y: number }>,
  threshold: number
): Map<string, number> {
  const n = items.length;
  const parent = items.map((_, i) => i);
  const find = (i: number): number => {
    if (parent[i] !== i) parent[i] = find(parent[i]);
    return parent[i];
  };
  const unite = (a: number, b: number) => {
    const ra = find(a);
    const rb = find(b);
    if (ra !== rb) parent[rb] = ra;
  };
  for (let i = 0; i < n; i++) {
    for (let j = i + 1; j < n; j++) {
      const dx = Math.abs(items[i].x - items[j].x);
      const dy = Math.abs(items[i].y - items[j].y);
      if (dx <= threshold && dy <= threshold) unite(i, j);
    }
  }
  const out = new Map<string, number>();
  for (let i = 0; i < n; i++) {
    out.set(items[i].id, find(i));
  }
  return out;
}

const TS_NEAR_ASSET_PX = 200;

type TsShapeRow = {
  shapeId: string;
  tsExternalId: string;
  tsName: string;
  x: number;
  y: number;
  alertingFill: boolean;
  fill: string;
  matchedRule: string;
  ruleGroupName: string | undefined;
};

type AssetRowWithRelated = {
  shapeId: string;
  name: string;
  externalId: string;
  x: number;
  y: number;
  alertingFill: boolean;
  fill: string;
  matchedRule: string;
  ruleGroupName: string | undefined;
  relatedTsShapes: TsShapeRow[];
};

/** User-facing related TS row — no external IDs or shape keys. */
type TsShapeOut = {
  tsName: string;
  alertingFill: boolean;
  statusNote: string;
  matchedRule: string;
  ruleGroupName: string | undefined;
};

type GroupAssetOut = {
  name: string;
  externalId: string;
  alertingFill: boolean;
  /** Human-readable status. "No active rule match" when no rule triggered. */
  statusNote: string;
  matchedRule: string;
  ruleGroupName: string | undefined;
  relatedTsShapes: TsShapeOut[];
};

type GroupOut = {
  groupPrefix: string;
  assets: GroupAssetOut[];
  divergent: boolean;
  hasAlertingFill: boolean;
  divergentDetails: string;
};

function parallelTrainStatusNote(matchedRule: string): string {
  const mr = matchedRule.trim();
  return mr || "No active rule match";
}

function buildParallelGroupDivergentDetails(rows: AssetRowWithRelated[]): string {
  return rows
    .map((r) => {
      const assetRule = r.matchedRule?.trim();
      const tsWithRules = r.relatedTsShapes.filter((t) => t.matchedRule?.trim());
      if (assetRule && tsWithRules.length > 0) {
        const tsPart = tsWithRules.map((t) => `${t.tsName}: ${t.matchedRule}`).join(", ");
        return `${r.name}: ${assetRule} (related TS: ${tsPart})`;
      }
      if (assetRule) return `${r.name}: ${assetRule}`;
      if (tsWithRules.length > 0) {
        return `${r.name}: ${tsWithRules.map((t) => `${t.tsName} — ${t.matchedRule}`).join(", ")}`;
      }
      return `${r.name}: no active rules`;
    })
    .join("; ");
}

export function handleGetCanvasAssetGroups(
  args: Record<string, unknown>,
  blueprint: BlueprintDefinition | undefined,
  evaluation: EvalRow[] | undefined,
  liveOrnate?: OrnateExport | undefined
): ToolExecutionResult {
  if (!blueprint) return { ok: false, text: "No blueprint loaded." };

  const pattern = args.pattern != null ? String(args.pattern).trim().toLowerCase() : "";
  const groupBy = args.groupBy === "spatial" ? "spatial" : ("name_prefix" as const);

  const shapesSource =
    liveOrnate !== undefined && liveOrnate !== null ? liveOrnate : blueprint.ornateShapes;
  const flat = flattenOrnateExport(shapesSource ?? ({} as OrnateExport));
  const groups = blueprint.ruleGroups || [];
  const evalByShape = new Map((evaluation ?? []).map((r) => [r.shapeKey, r]));

  type AssetRow = {
    shapeId: string;
    name: string;
    externalId: string;
    x: number;
    y: number;
    alertingFill: boolean;
    fill: string;
    matchedRule: string;
    ruleGroupName: string | undefined;
  };

  const assets: AssetRow[] = [];
  for (const n of flat) {
    const sid = shapeIdFromOrnateNode(n);
    if (!sid) continue;
    const attrs = n.attrs ?? {};
    const ext = attrs.coreAssetExternalId != null ? String(attrs.coreAssetExternalId).trim() : "";
    if (!ext) continue;

    const nm =
      attrs.coreAssetName != null && String(attrs.coreAssetName).trim()
        ? String(attrs.coreAssetName).trim()
        : ext
          ? ext
          : attrs.name != null
            ? String(attrs.name).trim()
            : sid;

    if (pattern && !nm.toLowerCase().includes(pattern)) continue;

    const row = evalByShape.get(sid);
    const ev = dominantEvalOccurrence(row, groups);
    const x = Number(attrs.x);
    const y = Number(attrs.y);
    assets.push({
      shapeId: sid,
      name: nm,
      externalId: ext,
      x: Number.isFinite(x) ? x : 0,
      y: Number.isFinite(y) ? y : 0,
      alertingFill: ev.alertingFill,
      fill: ev.fill,
      matchedRule: ev.matchedRule,
      ruleGroupName: ev.ruleGroupName,
    });
  }

  const tsShapes: TsShapeRow[] = [];
  for (const n of flat) {
    const sid = shapeIdFromOrnateNode(n);
    if (!sid) continue;
    const attrs = n.attrs ?? {};
    const tsExt =
      attrs.coreTimeseriesExternalId != null ? String(attrs.coreTimeseriesExternalId).trim() : "";
    if (!tsExt) continue;
    const tsName = resolveShapeMatchDisplayName(attrs, tsExt);
    const row = evalByShape.get(sid);
    const ev = dominantEvalOccurrence(row, groups);
    const x = Number(attrs.x);
    const y = Number(attrs.y);
    tsShapes.push({
      shapeId: sid,
      tsExternalId: tsExt,
      tsName,
      x: Number.isFinite(x) ? x : 0,
      y: Number.isFinite(y) ? y : 0,
      alertingFill: ev.alertingFill,
      fill: ev.fill,
      matchedRule: ev.matchedRule,
      ruleGroupName: ev.ruleGroupName,
    });
  }

  const withRelated: AssetRowWithRelated[] = assets.map((a) => ({
    ...a,
    relatedTsShapes: tsShapes.filter(
      (t) => Math.abs(t.x - a.x) <= TS_NEAR_ASSET_PX && Math.abs(t.y - a.y) <= TS_NEAR_ASSET_PX
    ),
  }));

  const resultGroups: GroupOut[] = [];

  const toGroupAssetOut = (r: AssetRowWithRelated): GroupAssetOut => ({
    name: r.name,
    externalId: r.externalId,
    alertingFill: r.alertingFill,
    statusNote: parallelTrainStatusNote(r.matchedRule),
    matchedRule: r.matchedRule,
    ruleGroupName: r.ruleGroupName,
    relatedTsShapes: r.relatedTsShapes.map((t) => ({
      tsName: t.tsName,
      alertingFill: t.alertingFill,
      statusNote: parallelTrainStatusNote(t.matchedRule),
      matchedRule: t.matchedRule,
      ruleGroupName: t.ruleGroupName,
    })),
  });

  if (groupBy === "spatial") {
    const clusters = clusterByProximity(
      withRelated.map((a) => ({ id: a.shapeId, x: a.x, y: a.y })),
      80
    );
    const byCluster = new Map<number, AssetRowWithRelated[]>();
    for (const a of withRelated) {
      const cid = clusters.get(a.shapeId) ?? 0;
      const arr = byCluster.get(cid) ?? [];
      arr.push(a);
      byCluster.set(cid, arr);
    }
    let idx = 0;
    for (const [, rows] of byCluster) {
      if (rows.length === 0) continue;
      idx += 1;
      const alertFlags = new Set(rows.map((r) => r.alertingFill));
      const hasAlertingFill = rows.some((r) => r.alertingFill);
      resultGroups.push({
        groupPrefix: `cluster-${idx}`,
        assets: rows.map(toGroupAssetOut),
        divergent: alertFlags.size > 1,
        hasAlertingFill,
        divergentDetails: buildParallelGroupDivergentDetails(rows),
      });
    }
  } else {
    const byPrefix = new Map<string, AssetRowWithRelated[]>();
    for (const a of withRelated) {
      const px = stripTrailingAlnumSuffix(a.name);
      const key = px || a.name;
      const arr = byPrefix.get(key) ?? [];
      arr.push(a);
      byPrefix.set(key, arr);
    }
    for (const [prefix, rows] of byPrefix) {
      if (rows.length < 1) continue;
      const alertFlags = new Set(rows.map((r) => r.alertingFill));
      const hasAlertingFill = rows.some((r) => r.alertingFill);
      const uniq = new Map<string, AssetRowWithRelated>();
      for (const r of rows) {
        const k = r.externalId || r.name;
        if (!uniq.has(k)) uniq.set(k, r);
      }
      const deduped = [...uniq.values()];
      resultGroups.push({
        groupPrefix: prefix,
        assets: deduped.map(toGroupAssetOut),
        divergent: alertFlags.size > 1,
        hasAlertingFill,
        divergentDetails: buildParallelGroupDivergentDetails(deduped),
      });
    }
  }

  // Collect rule group names assigned to matched shapes (for evaluate_rule_group hints).
  // pilot off: "can call evaluate_rule_group for each without needing a separate discovery step."
  const ruleGroupIdToName = new Map((blueprint.ruleGroups || []).map((g) => [g.id, g.name]));
  const assignedRuleGroupNameSet = new Set<string>();
  for (const a of withRelated) {
    const assignedIds = blueprint.shapeRuleGroups?.[a.shapeId] ?? [];
    for (const id of assignedIds) {
      const name = ruleGroupIdToName.get(id);
      if (name) assignedRuleGroupNameSet.add(name);
    }
  }
  const assignedRuleGroupNames = Array.from(assignedRuleGroupNameSet).sort();

  const sortedGroups = resultGroups.sort((a, b) => a.groupPrefix.localeCompare(b.groupPrefix));
  const { items: cappedGroups, ...listMeta } = applyListCap(
    sortedGroups,
    LIST_RESULT_CAPS.getCanvasAssetGroups
  );

  const payload = {
    groups: cappedGroups,
    ...listMeta,
    ...(assignedRuleGroupNames.length > 0
      ? {
          assignedRuleGroupNames,
          _note:
            "Use assignedRuleGroupNames directly with evaluate_rule_group for rule outcomes (works for disabled groups). Blueprint alertingFill here is ENABLED-only hints — not full outcomes.",
        }
      : {}),
  };
  return { ok: true, text: JSON.stringify(payload, null, 2) };
}

export function handleGetCommentThreads(
  args: Record<string, unknown>,
  blueprint: BlueprintDefinition | undefined,
  getOpenComments?: () => Map<string, BlueprintComment[]>,
  getResourceLabel?: (shapeId: string) => string
): ToolExecutionResult {
  const assetFilter = args.assetName != null ? String(args.assetName).trim().toLowerCase() : "";

  if (!getOpenComments || !getResourceLabel) {
    return { ok: false, text: "Comment context not available." };
  }

  const flat = blueprint?.ornateShapes ? flattenOrnateExport(blueprint.ornateShapes) : [];

  const shapeMatchesAsset = (shapeId: string): boolean => {
    if (!assetFilter) return true;
    const label = (getResourceLabel(shapeId) ?? "").toLowerCase();
    if (label.includes(assetFilter)) return true;
    const node = flat.find((n) => shapeIdFromOrnateNode(n) === shapeId);
    const attrs = (node?.attrs ?? {}) as Record<string, unknown>;
    const nm = attrs.coreAssetName != null ? String(attrs.coreAssetName).toLowerCase() : "";
    const ext =
      attrs.coreAssetExternalId != null ? String(attrs.coreAssetExternalId).toLowerCase() : "";
    const nameAttr = attrs.name != null ? String(attrs.name).toLowerCase() : "";
    return nm.includes(assetFilter) || ext.includes(assetFilter) || nameAttr.includes(assetFilter);
  };

  const rows = buildCommentThreadRows(getOpenComments, getResourceLabel, shapeMatchesAsset);

  const { items: threads, ...listMeta } = applyListCap(rows, LIST_RESULT_CAPS.getCommentThreads);
  const payload = { threads, ...listMeta };

  return {
    ok: true,
    text: JSON.stringify(payload, null, 2),
  };
}

/** True if any rule in the group binds a property on this DMS view (externalId). */
function ruleGroupUsesView(g: RuleGroup, viewExternalId: string): boolean {
  if (!viewExternalId) return true;
  for (const r of g.rules || []) {
    for (const b of r.propertyBinding || []) {
      if (b.view === viewExternalId) return true;
    }
  }
  return false;
}

function groupsMatchedInEvaluation(evaluation: EvalRow[] | undefined): Set<string> {
  const m = new Set<string>();
  if (!evaluation) return m;
  for (const row of evaluation) {
    for (const seg of row.output) {
      if (seg?.id && (seg.fill || seg.expression)) m.add(seg.id);
    }
  }
  return m;
}

function groupSortPriority(
  g: RuleGroup,
  bp: BlueprintDefinition,
  evaluation: EvalRow[] | undefined,
  matched: Set<string>
): [number, number, string] {
  const inEval = matched.has(g.id) ? 1 : 0;
  let hasAlerting = 0;
  if (evaluation) {
    for (const row of evaluation) {
      if (!(bp.shapeRuleGroups?.[row.shapeKey] ?? []).includes(g.id)) continue;
      const fill = effectiveDisplayFill(row.output);
      if (isAlertingFill(fill)) hasAlerting = 1;
    }
  }
  return [inEval, hasAlerting, g.name];
}

function formatBindingCompact(b: PropertyBinding): string {
  const sub = b.subExtractor != null ? `:${b.subExtractor}` : "";
  return `${b.space}/${b.view}/${b.version}/${b.property} ${b.extractor}${sub}`;
}

export async function handleEvaluateRuleGroup(
  args: Record<string, unknown>,
  blueprint: BlueprintDefinition | undefined,
  sdk: CogniteClient,
  liveOrnate?: OrnateExport,
  appSettings: AppSettings = getAppSettingsFromNode()
): Promise<ToolExecutionResult> {
  if (!blueprint) return { ok: false, text: "No blueprint loaded." };

  const ruleGroupName = String(args.ruleGroupName || "").trim();
  const group = findGroupByName(blueprint.ruleGroups, ruleGroupName);
  const evalResult =
    group && isRelationRuleGroup(group)
      ? await evaluateOneRelationRuleGroup(
          { ruleGroupName },
          blueprint,
          sdk,
          liveOrnate,
          appSettings
        )
      : await evaluateOneRuleGroup({ ruleGroupName }, blueprint, sdk, liveOrnate, appSettings);
  if (!evalResult.ok) return { ok: false, text: evalResult.text };

  const { filteredMatches, scoped } = filterRuleGroupMatchesByAssetScope(
    evalResult.data.matches,
    args.assetExternalIds,
    { assetNames: args.assetNames, liveOrnate }
  );

  const {
    matches: rankedMatches,
    sorted,
    capped,
    sortedByResolvedValueField: actualSortKey,
    sortWarning,
  } = sortAndCapRuleGroupMatches(filteredMatches, args.sortByResolvedValueField, args.topN);

  const { items: sortedMatches, ...listMeta } = applyListCap(
    rankedMatches,
    LIST_RESULT_CAPS.evaluateRuleGroup
  );

  const result = {
    ...evalResult.data,
    ...listMeta,
    matches: sortedMatches,
    ...(group && isRelationRuleGroup(group) ? { isRelationGroup: true } : {}),
    ...(scoped ? { scopedMatchCount: filteredMatches.length } : {}),
    ...(sorted && actualSortKey ? { sortedByResolvedValueField: actualSortKey } : {}),
    ...(sortWarning ? { sortWarning } : {}),
    ...(capped && typeof args.topN === "number" ? { topNApplied: Math.floor(args.topN) } : {}),
  };

  return {
    ok: true,
    text: JSON.stringify(result, null, 2),
  };
}

function conditionPasses(
  match: import("./ruleGroupEvaluation").RuleGroupShapeMatch,
  ruleNameFilter: string | undefined,
  resolvedValueFilter: Record<string, unknown> | undefined
): boolean {
  if (ruleNameFilter && !ruleLabelMatchesValue(match.matchedRule ?? "", ruleNameFilter)) {
    return false;
  }
  if (!resolvedValueFilter || Object.keys(resolvedValueFilter).length === 0) {
    return true;
  }
  if (
    typeof resolvedValueFilter.propertyKey === "string" &&
    resolvedValueFilter.propertyKey.trim()
  ) {
    const propertyKey = resolvedValueFilter.propertyKey.trim();
    const gt = typeof resolvedValueFilter.gt === "number" ? resolvedValueFilter.gt : undefined;
    const gte = typeof resolvedValueFilter.gte === "number" ? resolvedValueFilter.gte : undefined;
    const lt = typeof resolvedValueFilter.lt === "number" ? resolvedValueFilter.lt : undefined;
    const lte = typeof resolvedValueFilter.lte === "number" ? resolvedValueFilter.lte : undefined;
    const value = match.resolvedValues?.[propertyKey];
    if (value === undefined) return false;
    const numValue = typeof value === "number" ? value : Number(value);
    if (gt !== undefined && numValue <= gt) return false;
    if (gte !== undefined && numValue < gte) return false;
    if (lt !== undefined && numValue >= lt) return false;
    if (lte !== undefined && numValue > lte) return false;
    return true;
  }
  return applyResolvedValueFilter([match], resolvedValueFilter).length === 1;
}

/**
 * Evaluates multiple rule groups and returns shapes matching ALL conditions (by externalId).
 */
export async function handleQueryRuleGroupIntersection(
  args: Record<string, unknown>,
  blueprint: BlueprintDefinition | undefined,
  sdk: CogniteClient,
  liveOrnate?: OrnateExport,
  appSettings: AppSettings = getAppSettingsFromNode()
): Promise<ToolExecutionResult> {
  if (!blueprint) return { ok: false, text: "No blueprint loaded." };

  const conditions = args.conditions;
  if (!Array.isArray(conditions) || conditions.length === 0) {
    return { ok: false, text: "conditions array is required with at least one entry." };
  }

  const groupSets: import("./ruleGroupEvaluation").RuleGroupShapeMatch[][] = [];
  const groupsEvaluated: string[] = [];
  const groupBreakdown: Array<{
    groupName: string;
    shapesAssigned: number;
    shapesWithData: number;
    availableRuleNames: string[];
    firedRuleNames: string[];
    totalMatchesBeforeFilter: number;
    ruleNameFilter?: string;
    matchCount: number;
    warning?: string;
  }> = [];

  for (const cond of conditions) {
    if (!cond || typeof cond !== "object") {
      return { ok: false, text: "Each condition must be an object with ruleGroupName." };
    }
    const c = cond as Record<string, unknown>;
    const ruleGroupName = String(c.ruleGroupName || "").trim();
    if (!ruleGroupName) {
      return { ok: false, text: "Each condition must include ruleGroupName." };
    }

    const evalResult = await evaluateOneRuleGroup(
      { ruleGroupName },
      blueprint,
      sdk,
      liveOrnate,
      appSettings
    );
    if (!evalResult.ok) return { ok: false, text: evalResult.text };

    groupsEvaluated.push(evalResult.data.groupName);
    const filter =
      c.resolvedValueFilter && typeof c.resolvedValueFilter === "object"
        ? (c.resolvedValueFilter as Record<string, unknown>)
        : undefined;
    const ruleNameFilter =
      typeof c.ruleNameFilter === "string" ? c.ruleNameFilter.trim() : undefined;
    const unfilteredMatches = evalResult.data.matches.filter((m) =>
      conditionPasses(m, undefined, filter)
    );
    const groupMatches = evalResult.data.matches.filter((m) =>
      conditionPasses(m, ruleNameFilter, filter)
    );
    groupSets.push(groupMatches);

    const availableRuleNames = evalResult.data.ruleNames ?? [];
    const firedRuleNames = Array.from(
      new Set(unfilteredMatches.map((m) => m.matchedRule ?? "").filter(Boolean))
    );

    const shapesWithData = evalResult.data.shapesWithData ?? 0;
    const warning =
      ruleNameFilter && groupMatches.length === 0 && unfilteredMatches.length > 0
        ? `ruleNameFilter "${ruleNameFilter}" matched 0 of ${unfilteredMatches.length} tags. Fired rule names in this group: [${firedRuleNames.join(", ")}]. Check that the filter string matches one of these exactly (or as a substring/number).`
        : availableRuleNames.length > 0 && unfilteredMatches.length === 0
          ? shapesWithData > 0 && (evalResult.data.shapesAssigned ?? 0) > 0
            ? `Rules evaluated for ${shapesWithData} shapes with data, but no shape met the threshold. The rule is working — no shapes currently exceed the condition.`
            : "This group's rules fired for 0 tags. Property bindings for this group may not be resolving correctly — consider using a group whose bindings are known to work (e.g. a combined group that fetches the same properties)."
          : undefined;

    groupBreakdown.push({
      groupName: evalResult.data.groupName,
      shapesAssigned: evalResult.data.shapesAssigned ?? 0,
      shapesWithData: evalResult.data.shapesWithData ?? 0,
      availableRuleNames,
      firedRuleNames,
      totalMatchesBeforeFilter: unfilteredMatches.length,
      ...(ruleNameFilter ? { ruleNameFilter } : {}),
      matchCount: groupMatches.length,
      ...(warning ? { warning } : {}),
    });
  }

  let intersectedByExternalId: Set<string> =
    groupSets.length > 0 ? new Set(groupSets[0].map((m) => m.externalId)) : new Set();
  for (let gi = 1; gi < groupSets.length; gi++) {
    const groupSet = new Set(groupSets[gi].map((m) => m.externalId));
    intersectedByExternalId = new Set(
      [...intersectedByExternalId].filter((id) => groupSet.has(id))
    );
  }

  const extIdToGroupData = new Map<
    string,
    Record<
      string,
      { matchedRule: string | null; resolvedValues: Record<string, RuleValue>; name: string }
    >
  >();
  for (let gi = 0; gi < groupSets.length; gi++) {
    const groupName = groupsEvaluated[gi];
    for (const m of groupSets[gi]) {
      if (!extIdToGroupData.has(m.externalId)) extIdToGroupData.set(m.externalId, {});
      extIdToGroupData.get(m.externalId)![groupName] = {
        matchedRule: m.matchedRule ?? null,
        resolvedValues: m.resolvedValues ?? {},
        name: m.name,
      };
    }
  }

  const matchedShapes = Array.from(intersectedByExternalId).map((extId) => {
    const groupData = extIdToGroupData.get(extId);
    const name = groupData ? Object.values(groupData)[0]?.name : "";
    const resolvedValues: Record<
      string,
      { matchedRule: string | null; resolvedValues: Record<string, RuleValue>; name: string }
    > = {};
    for (const groupName of groupsEvaluated) {
      const data = groupData?.[groupName];
      if (data) {
        resolvedValues[groupName] = data;
      }
    }
    return { name, externalId: extId, resolvedValues };
  });

  const rawIntersectionCount = intersectedByExternalId.size;
  const totalIntersection = matchedShapes.length;

  const expressions = groupsEvaluated.map((groupName, gi) => {
    const cond = conditions[gi] as Record<string, unknown>;
    const g = groupBreakdown[gi];
    let conditionApplied: string | undefined;
    if (cond.ruleNameFilter) {
      conditionApplied = `ruleNameFilter: "${cond.ruleNameFilter}"`;
    } else if (cond.resolvedValueFilter) {
      const rvf = cond.resolvedValueFilter as Record<string, unknown>;
      const pk = rvf.propertyKey;
      if (rvf.gt !== undefined) conditionApplied = `${pk} > ${rvf.gt}`;
      else if (rvf.gte !== undefined) conditionApplied = `${pk} >= ${rvf.gte}`;
      else if (rvf.lt !== undefined) conditionApplied = `${pk} < ${rvf.lt}`;
      else if (rvf.lte !== undefined) conditionApplied = `${pk} <= ${rvf.lte}`;
    }
    return {
      groupName,
      matchCount: g.matchCount,
      shapesWithData: g.shapesWithData,
      ...(conditionApplied ? { conditionApplied } : {}),
      ...(g.warning ? { warning: g.warning } : {}),
    };
  });

  const payload = {
    matchedShapes,
    matchCount: totalIntersection,
    groupsEvaluated,
    groupBreakdown,
    summary: {
      countBasis: "unique shapes by externalId",
      expressions,
      rawIntersectionCount,
      totalIntersection,
    },
  };

  return {
    ok: true,
    text: JSON.stringify(payload, null, 2),
  };
}

/**
 * Rich [Blueprint Context] for the agent: stable sections first, evaluation-heavy tail last (prompt cache).
 *
 * Pre-computed per intent in `useBlueprintAgentContext` for `default` and `report`.
 *
 * **Sections (in order):**
 * 1. **Header** — `[Blueprint Context]`, blueprint display name, legend (`[G]` group, `[B]` bundle, shorthand for extractors).
 * 2. **Write-only** (`intent === "write"`) — CRITICAL line on exact DMS property ids; **Verbatim bindings** (optionally
 *    filtered by configured Asset / Time Series view when `targetHint` is set); shortcut to reuse catalog tuples;
 *    hint-aware create/write guidance; **Target view for this rule** (scoped) or full **DM views** list.
 * 3. **DM views** (when not write-scoped) — For each app-config view label (`APP_SETTINGS_VIEW_KEYS`): `label: space/externalId@version`.
 * 4. **Shapes** — Counts: total shapes, shapes with asset link, shapes with timeseries link.
 * 5. **Bundles & groups (skeleton)** — Each bundle `[B]` with enabled, bulk-apply, member group names; each group `[G]`
 *    with enabled, shape assignment count, rule count, which bundle(s) or `ungrouped`. For scoped **`write`**
 *    (`targetHint` asset/timeseries), only groups that include at least one binding on that view appear; bundles list
 *    only those members (pure off-view bundles omitted).
 * 6. **Rule detail (tier 3)** — Groups sorted by evaluation relevance (or alphabetically if no eval); per rule:
 *    expression, default fill, compact bindings. Emitted under a **character budget** (`getLimits().preambleMaxChars` minus base +
 *    reserved tail); omitted groups get a one-line notice to call `get_blueprint_context`.
 * 7. **Live evaluation summary** — Write intent only: per-fill counts from canvas eval (orientation).
 *    Default/report (chat): client-first — evaluate_rule_group / query_rule_group_intersection (catalog names); server tools for scope or non-rule-group properties only.
 * 8. **Footer** — `[End Context]`. Entire block capped at **12_000** characters; overflow ends with `…[truncated]`.
 */
export function buildBlueprintRichPreamble(
  bp: BlueprintDefinition,
  evaluation: EvalRow[] | undefined,
  appDmConfig: AppSettings,
  intent: PreambleIntent,
  targetHint: PreambleTargetHint = "both"
): string {
  const out: string[] = [];
  out.push("[Blueprint Context]");
  out.push(`Blueprint: "${bp.name}"`);
  if (bp.externalId?.trim()) {
    out.push(`Blueprint externalId (CanvasShape.blueprint filter): "${bp.externalId.trim()}"`);
    out.push(`Query Blueprint Data Model view_space: ${BLUEPRINT_SPACE}`);
  }
  out.push("");

  const assetViewCfg = getResourceViewFromAppSettings(appDmConfig, "Asset");
  const tsViewCfg = getResourceViewFromAppSettings(appDmConfig, "Time Series");
  const assetViewId = assetViewCfg?.externalId.trim() ?? "";
  const tsViewId = tsViewCfg?.externalId.trim() ?? "";

  const catalogViewFilter =
    intent === "write" && targetHint === "asset" && assetViewId
      ? assetViewId
      : intent === "write" && targetHint === "timeseries" && tsViewId
        ? tsViewId
        : undefined;

  if (intent === "write") {
    out.push("CRITICAL — DMS property identifiers:");
    out.push(
      "  propertyBinding.property must be an exact schema name from get_view_properties, never a paraphrase."
    );
    out.push(
      "  Call get_view_properties before using a new property; confirm with the user if several match."
    );
    out.push("");
    out.push("Verbatim bindings on this blueprint:");
    const cat = verbatimBindingCatalogLines(bp, catalogViewFilter);
    if (cat.length === 0) {
      out.push("  (none — use get_view_properties first.)");
    } else {
      for (const line of cat) out.push(line);
    }
    out.push("");
    out.push(
      "Shortcut — if the binding you need is already listed above, use that exact tuple (space / view / version / property / extractor) directly in propertyBinding WITHOUT calling get_view_properties. Only call get_view_properties for properties NOT in the catalog."
    );
    out.push("");
    if (targetHint === "asset") {
      out.push("Create / write — scoped to Asset:");
      out.push("  Use the Asset view below. Bind against asset instance properties.");
      out.push(
        "  Lines in the catalog above are from *existing* rules only — not default variables unless they match the user's ask."
      );
      out.push(
        "  Never bind an unrelated metric from the catalog unless the user explicitly asked for that metric."
      );
    } else if (targetHint === "timeseries") {
      out.push("Create / write — scoped to Time Series:");
      out.push(
        "  Use the Time Series view below. For latest reading / threshold / range rules: property=latest_value, extractor=CURRENT_VALUE."
      );
      out.push(
        "  Expression variables must be `latest_value` (e.g. latest_value >= 20 && latest_value <= 100). Do NOT use name, externalId, or other DMS metadata for sensor value comparisons."
      );
      out.push(
        "  Lines in the catalog above are from *existing* rules only — not default variables unless they match the user's ask."
      );
      out.push(
        "  Never bind an unrelated metric from the catalog unless the user explicitly asked for that metric."
      );
    } else {
      out.push("Create / write — do not cargo-cult the catalog:");
      out.push(
        "  Lines above are bindings from *existing* rules only. They are NOT default variables for a new request."
      );
      out.push(
        "  If the user says **name** (equipment / asset / tag name → compare to text like 'test'), resolve the **Asset** view (DM views → Asset row), call get_view_properties for that space/view/version, then bind the schema **property** that holds the display name—typically use extractor **NAME**. Expression variables must equal propertyBinding.property."
      );
      out.push(
        "  Never bind an unrelated metric from the catalog (e.g. likelihood / risk / corrosion) unless the user explicitly asked for that metric."
      );
    }
    out.push("");
  }

  const scopedWriteAsset = intent === "write" && targetHint === "asset" && assetViewId;
  const scopedWriteTs = intent === "write" && targetHint === "timeseries" && tsViewId;

  if (scopedWriteAsset) {
    const v = assetViewCfg;
    out.push("Target view for this rule:");
    if (v) {
      out.push(`  Asset: ${v.space}/${v.externalId}@${v.version}`);
    }
  } else if (scopedWriteTs) {
    const v = tsViewCfg;
    out.push("Target view for this rule:");
    if (v) {
      out.push(`  Time Series: ${v.space}/${v.externalId}@${v.version}`);
    }
  } else {
    out.push("DM views:");
    for (const label of APP_SETTINGS_VIEW_KEYS) {
      const v = appDmConfig[label];
      if (!v || typeof v !== "object" || !("externalId" in v)) continue;
      out.push(`  ${label}: ${v.space}/${v.externalId}@${v.version}`);
    }
  }
  out.push("");

  const stats = blueprintCanvasShapeStats(bp);
  const allow = blueprintCanvasResourceAllowLists(bp);
  out.push(
    `Shapes: ${stats.withAsset} asset-linked, ${stats.withTimeseries} TS, ${allow.assetExternalIds.length} unique assets`
  );
  if (intent === "write") {
    out.push(
      `  (approx ${allow.assetExternalIds.length} unique equipment asset ids, ${allow.timeseriesExternalIds.length} unique ts ids — for write/scoping hints only)`
    );
  }
  out.push("Blueprint IDs NOT in this preamble.");
  out.push("Enterprise without a rule group: query_enterprise_data scoped.");
  out.push(
    "Properties not covered by any rule group: query_enterprise_data scoped to the blueprint (limit 5000)."
  );
  out.push(
    "When matching assets in enterprise data responses, use externalId from prior tool results — display names are not unique."
  );
  out.push("");

  const bundles = bp.ruleBundles || [];
  const groups = bp.ruleGroups || [];
  const matched = groupsMatchedInEvaluation(evaluation);

  const preambleViewFilterId =
    intent === "write" && targetHint === "asset" && assetViewId
      ? assetViewId
      : intent === "write" && targetHint === "timeseries" && tsViewId
        ? tsViewId
        : null;
  const groupsForPreamble =
    preambleViewFilterId != null
      ? groups.filter((g) => ruleGroupUsesView(g, preambleViewFilterId))
      : groups;

  // For chat/read/report intents, use flat rule group list; for write intent, keep verbose skeleton
  if (intent === "write") {
    out.push("Bundles & groups (skeleton):");
    const skeletonLines: string[] = [];
    if (bundles.length === 0 && groupsForPreamble.length === 0) {
      skeletonLines.push("  (none)");
    } else {
      for (const b of bundles) {
        const nb = normalizeRuleBundle(b);
        const memNames = (b.ruleGroupIds || [])
          .map((id) => groups.find((g) => g.id === id))
          .filter(
            (g): g is RuleGroup => g != null && ruleGroupUsesView(g, preambleViewFilterId ?? "")
          )
          .map((g) => g.name);
        if (memNames.length === 0 && preambleViewFilterId != null) continue;
        skeletonLines.push(
          `[B] "${b.name}" | ${nb.enabled ? "on" : "off"} | bulk=${nb.bulkApply !== false ? "y" : "n"} | mem:${memNames.join(",") || "—"}`
        );
      }
      for (const g of groupsForPreamble) {
        const bundlesContaining = bundles.filter((bf) => (bf.ruleGroupIds || []).includes(g.id));
        const bundleLbl =
          bundlesContaining.length > 0
            ? bundlesContaining.map((x) => `"${x.name}"`).join("+")
            : "ungrouped";
        const sh = assignmentCountForGroup(bp, g.id);
        const rc = (g.rules || []).length;
        skeletonLines.push(
          `[G] "${g.name}" | ${g.enabled !== false ? "on" : "off"} | ${sh}sh | ${rc}r | b:${bundleLbl}`
        );
      }
      if (skeletonLines.length === 0) {
        skeletonLines.push(
          "  (no groups bind this view — full list omitted for scoped create-rule context.)"
        );
      }
    }
    for (const line of skeletonLines) out.push(line);
    out.push("");
  } else {
    out.push(formatRuleGroupCatalogLine(groupsForPreamble));
    out.push("");
  }

  const sortedGroups = [...groupsForPreamble].sort((a, b) => {
    const [ma, sa, na] = groupSortPriority(a, bp, evaluation, matched);
    const [mb, sb, nb] = groupSortPriority(b, bp, evaluation, matched);
    if (ma !== mb) return mb - ma;
    if (sa !== sb) return sb - sa;
    return na.localeCompare(nb);
  });

  const summaryParsed = intent === "write" ? getRuleEvaluationSummary(bp, evaluation) : null;

  // For write intent, include rule detail section; for chat/read, skip it (on-demand via tools)
  if (intent === "write") {
    const baseLen = out.join("\n").length;
    const reservedTail =
      600 +
      (summaryParsed?.byFill && Object.keys(summaryParsed.byFill).length > 0
        ? JSON.stringify(summaryParsed.byFill).length + 400
        : 200);
    let tier3Budget = Math.max(0, getLimits().preambleMaxChars - baseLen - reservedTail);

    const tier3Parts: string[] = [];
    tier3Parts.push("Rule detail (expressions + bindings, highest-impact groups first):");
    let omittedGroups = 0;

    const candidates =
      evaluation?.length && matched.size > 0
        ? sortedGroups.filter((g) => matched.has(g.id))
        : [...groupsForPreamble].sort((a, b) => a.name.localeCompare(b.name));

    for (const g of candidates) {
      const rules = g.rules || [];
      const block: string[] = [];
      block.push(`[G] "${g.name}"`);
      rules.forEach((r, idx) => {
        const binds = (r.propertyBinding || []).map(formatBindingCompact).join(" | ");
        const fill = r.output?.fill ?? "";
        block.push(`  r${idx + 1}: ${r.expression} → ${fill}${binds ? ` | ${binds}` : ""}`);
      });
      const chunk = block.join("\n");
      if (tier3Budget - chunk.length < 0) {
        omittedGroups += 1;
        continue;
      }
      tier3Parts.push(chunk);
      tier3Budget -= chunk.length + 1;
    }

    if (omittedGroups > 0) {
      tier3Parts.push(
        `[${omittedGroups} groups omitted — call get_blueprint_context for full expressions.]`
      );
    }
    out.push(tier3Parts.join("\n\n"));
    out.push("");
  }

  if (intent === "write") {
    out.push("Live evaluation summary:");
    if (!evaluation?.length) {
      out.push("  (no evaluation snapshot yet)");
    } else {
      const bf = summaryParsed?.byFill ?? {};
      const parts: string[] = [];
      for (const [fill, meta] of Object.entries(bf)) {
        const alert = meta.alerting ? "alert" : "ok";
        const trig = (meta.triggeredBy ?? []).slice(0, 4).join("|");
        parts.push(`${fill}×${meta.count ?? 0} ${alert}${trig ? ` tg:${trig}` : ""}`);
      }
      out.push(`  fills: ${parts.join("; ") || "(none)"}`);
      const brg = summaryParsed?.byRuleGroup ?? {};
      const groupCount = Object.keys(brg).length;
      let totalAlerting = 0;
      for (const x of Object.values(brg)) {
        totalAlerting += x.alerting;
      }
      out.push(
        `  ${groupCount} rule groups evaluated | ${totalAlerting} alerting-fill shape-matches`
      );
      out.push(
        "  (Enabled groups only in this summary — disabled groups need evaluate_rule_group. Exact group names are in the Rule group catalog.)"
      );
    }
    out.push("");
  }

  for (const line of buildTerminologyPreambleLines(getCustomerVocabulary())) {
    out.push(line);
  }

  out.push("[End Context]");
  let text = out.join("\n");
  if (text.length > getLimits().preambleMaxChars) {
    text = `${text.slice(0, getLimits().preambleMaxChars - 80)}\n…[truncated]\n[End Context]`;
  }
  return text;
}

export async function dispatchBlueprintClientTool(
  toolName: string,
  args: Record<string, unknown>,
  ctx: {
    blueprint: BlueprintDefinition | undefined;
    evaluation: EvalRow[] | undefined;
    appDmConfig: AppSettings;
    sdk: CogniteClient;
    /** When set, assign_rule_group_to_shapes previews use live Konva export instead of atom-only shapes. */
    getLiveOrnateExport?: () => OrnateExport | undefined;
    getOpenCommentRootsByShapeId?: () => Map<string, BlueprintComment[]>;
    getCommentResourceLabel?: (shapeId: string) => string;
  }
): Promise<ToolExecutionResult | null> {
  const {
    blueprint,
    evaluation,
    appDmConfig,
    sdk,
    getLiveOrnateExport,
    getOpenCommentRootsByShapeId,
    getCommentResourceLabel,
  } = ctx;
  switch (toolName) {
    case "get_blueprint_context":
      return handleGetBlueprintContext(blueprint, evaluation, appDmConfig);
    case "get_blueprint_report_data":
      return handleGetBlueprintReportData(
        blueprint,
        evaluation,
        sdk,
        {
          getOpenCommentRootsByShapeId,
          getCommentResourceLabel,
        },
        getLiveOrnateExport?.(),
        appDmConfig
      );
    case "get_canvas_asset_groups":
      return handleGetCanvasAssetGroups(args, blueprint, evaluation, getLiveOrnateExport?.());
    case "get_comment_threads":
      return handleGetCommentThreads(
        args,
        blueprint,
        getOpenCommentRootsByShapeId,
        getCommentResourceLabel
      );
    case "get_view_properties":
      return handleGetViewProperties(args, sdk);
    case "create_rule_group":
      return handleCreateRuleGroup(args, blueprint, await bindingIndexForRules(sdk, args.rules));
    case "evaluate_rule_group":
      return await handleEvaluateRuleGroup(
        args,
        blueprint,
        sdk,
        getLiveOrnateExport?.(),
        appDmConfig
      );
    case "query_rule_group_intersection":
      return await handleQueryRuleGroupIntersection(
        args,
        blueprint,
        sdk,
        getLiveOrnateExport?.(),
        appDmConfig
      );
    case "get_timeseries_values":
      return await handleGetBlueprintTimeseriesValues(
        args,
        blueprint,
        sdk,
        appDmConfig,
        getLiveOrnateExport?.()
      );
    default:
      return null;
  }
}
