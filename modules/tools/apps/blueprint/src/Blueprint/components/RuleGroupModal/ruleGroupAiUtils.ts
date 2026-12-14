/**
 * Shared AI rule-generation helpers for RuleGroupModal (extracted from CreateRuleWithAIModal).
 */

import type { PreambleTargetHint } from "@/Blueprint/agent/blueprintAgentIntent";
import {
  normalizeNewRuleFillOpacity,
  normalizeRelationRuleFillOpacity,
} from "@/Blueprint/agent/ruleFillOpacity";
import {
  type RuleGroupScopeDraft,
  type ScopeCanvasShape,
  resourceDetailsFromShapes,
} from "@/Blueprint/components/RuleGroupScopeEditor/scope-draft";
import type { PropertyBinding, Rule, RuleOutput } from "@/Blueprint/typings";
import { normalizeRuleComparisonLiterals } from "@/Blueprint/utils/normalizeRuleComparisonLiterals";
import { resolveRuleDisplayName } from "@/Blueprint/utils/rule-expression-label";
import { v4 as uuid } from "uuid";

const DEFAULT_NEW_FILL = "#cccccc";

export type EditableRuleDraft = {
  id: string;
  name?: string;
  expression: string;
  fill: string;
  stroke?: string;
  strokeWidth?: number;
  text?: string;
  propertyBinding: PropertyBinding;
  relationView?: { space: string; externalId: string; version: string };
  relationLinkProperty?: string;
  relationFilterCondition?: string;
};

/** Where the AI says a new group applies: every resource of a kind, or the ones it names. */
export const ASSIGN_TARGETS = new Set([
  "all_asset_shapes",
  "all_timeseries_shapes",
  "all",
  "specific",
]);

export const CREATE_RULE_AI_TASK_PREFIX = [
  "Modal task — create rule group from natural language:",
  '- "Name" for asset-linked shapes means the linked asset instance display name: use DM views → Asset, call get_view_properties for that view, bind the correct schema property with extractor NAME unless the schema dictates otherwise.',
  '- "Latest value" / "current reading" / numeric threshold on timeseries shapes: bind property `latest_value` with extractor CURRENT_VALUE on the Time Series view — NOT name, externalId, or other DMS metadata. Expression variables must be `latest_value` (e.g. `latest_value >= 20 && latest_value <= 100`).',
  "Do not choose property identifiers only because they appear under Verbatim bindings on other rule groups (e.g. likelihood / risk).",
  "Each rule in `rules` must include a short `name` label (shown in the rules sidebar), distinct from the group `name`.",
  'Set rule group title (`name`) to summarize the full conditional (e.g. red when name equals "test", green otherwise), not a single fragment.',
  "Rule fill colors: use #22c55e for in-range / safe (green) and #ef4444 for breach / adverse (red) — not pure #00ff00 or #ff0000.",
  "For relation rules with relationFilterCondition: call get_view_properties on the relationView (e.g. WorkOrder) and use exact property ids — casing matters (e.g. Status not status).",
  'Complement / "if not" case: invert the aggregation boolean (`_any == false`) with the SAME relationFilterCondition as the positive branch.',
].join("\n");

function asRecord(v: unknown): Record<string, unknown> | null {
  return v != null && typeof v === "object" && !Array.isArray(v)
    ? (v as Record<string, unknown>)
    : null;
}

function asViewRef(v: unknown): EditableRuleDraft["relationView"] | undefined {
  const o = asRecord(v);
  if (!o || typeof o.externalId !== "string") return undefined;
  return {
    space: String(o.space ?? ""),
    externalId: String(o.externalId),
    version: String(o.version ?? ""),
  };
}

/** Hoist relation fields from rule top-level or nested propertyBinding (AI may use either). */
export function extractAiRelationFields(ruleItem: Record<string, unknown>): {
  relationView?: EditableRuleDraft["relationView"];
  relationLinkProperty?: string;
  relationFilterCondition?: string;
} {
  const pb = asRecord(ruleItem.propertyBinding);
  const relationView = asViewRef(ruleItem.relationView) ?? asViewRef(pb?.relationView);
  const relationLinkProperty =
    ruleItem.relationLinkProperty != null
      ? String(ruleItem.relationLinkProperty).trim()
      : pb?.relationLinkProperty != null
        ? String(pb.relationLinkProperty).trim()
        : undefined;
  const relationFilterCondition =
    ruleItem.relationFilterCondition != null
      ? String(ruleItem.relationFilterCondition)
      : pb?.relationFilterCondition != null
        ? String(pb.relationFilterCondition)
        : undefined;
  return {
    relationView,
    relationLinkProperty: relationLinkProperty || undefined,
    relationFilterCondition,
  };
}

export function pendingActionToDrafts(pending: unknown): EditableRuleDraft[] {
  const pa = pending as Record<string, unknown> | null | undefined;
  const rules = pa?.rules;
  if (!Array.isArray(rules)) return [];

  const drafts = (rules as Record<string, unknown>[]).map((r) => {
    const relation = extractAiRelationFields(r);
    return {
      id: uuid(),
      name: r.name != null ? String(r.name) : undefined,
      expression: String(r.expression ?? ""),
      fill:
        relation.relationView != null && relation.relationLinkProperty != null
          ? normalizeRelationRuleFillOpacity(String(r.fill ?? DEFAULT_NEW_FILL))
          : normalizeNewRuleFillOpacity(String(r.fill ?? DEFAULT_NEW_FILL)),
      stroke: r.stroke != null ? String(r.stroke) : undefined,
      strokeWidth: typeof r.strokeWidth === "number" ? r.strokeWidth : undefined,
      text: r.text != null ? String(r.text) : undefined,
      propertyBinding: r.propertyBinding as PropertyBinding,
      ...relation,
    };
  });
  return drafts;
}

export function detectTargetHint(text: string): PreambleTargetHint {
  const t = text.toLowerCase();
  const hasTs = /time[\s-]?series|timeseries|\bts\b|sensor|datapoint|latest value|timestamp/.test(
    t
  );
  const hasAsset =
    /\bassets?\b|equipment|tag name|name is|name equals|name ==|all asset|asset shape/.test(t);
  if (hasTs && !hasAsset) return "timeseries";
  if (hasAsset && !hasTs) return "asset";
  return "both";
}

/** Convert AI draft rows into blueprint Rule objects (preserves relation field merge). */
export function aiDraftsToRules(drafts: Array<Omit<EditableRuleDraft, "id">>): Rule<RuleOutput>[] {
  const normalizationTrace: Array<{
    index: number;
    expressionBefore: string;
    expressionAfter: string;
    relationFilterCondition?: string;
  }> = [];

  const rules = drafts.map((r, index) => {
    const bindingProperty = r.propertyBinding.property;
    const expressionBefore = r.expression.trim();
    const expression = normalizeRuleComparisonLiterals(
      expressionBefore,
      bindingProperty ? [bindingProperty] : []
    );
    normalizationTrace.push({
      index,
      expressionBefore,
      expressionAfter: expression,
      relationFilterCondition: r.relationFilterCondition,
    });
    const propertyBinding = [
      r.relationView && r.relationLinkProperty
        ? {
            ...r.propertyBinding,
            relationType: "reverse_direct" as const,
            relationView: r.relationView,
            relationLinkProperty: r.relationLinkProperty,
            ...(r.relationFilterCondition
              ? { relationFilterCondition: r.relationFilterCondition }
              : {}),
          }
        : { ...r.propertyBinding },
    ];
    const ruleName = resolveRuleDisplayName(r.name, expression, propertyBinding);
    return {
      id: uuid(),
      type: "single" as const,
      expression,
      enabled: true,
      ...(ruleName ? { name: ruleName } : {}),
      output: {
        fill:
          r.relationView && r.relationLinkProperty
            ? normalizeRelationRuleFillOpacity(r.fill)
            : normalizeNewRuleFillOpacity(r.fill),
        stroke: r.stroke,
        strokeWidth: r.strokeWidth,
        text: r.text,
      },
      propertyBinding,
    };
  });
  return rules;
}

export type AiApplyMeta = {
  bundleName?: string;
  assignTarget?: "all_asset_shapes" | "all_timeseries_shapes" | "all" | "specific";
  /** The resources (externalIds) a "specific" target names. */
  assignResources?: string[];
};

function stringList(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  return [...new Set(value.map((v) => String(v ?? "").trim()).filter(Boolean))];
}

export function extractAiApplyMeta(preview: Record<string, unknown> | undefined): AiApplyMeta {
  const bundleName = preview?.bundleName != null ? String(preview.bundleName).trim() : undefined;
  const assignTargetRaw = preview?.assignTarget;
  const assignTarget =
    typeof assignTargetRaw === "string" && ASSIGN_TARGETS.has(assignTargetRaw)
      ? (assignTargetRaw as AiApplyMeta["assignTarget"])
      : undefined;
  const assignResources = stringList(preview?.assignResourceExternalIds);
  return {
    bundleName: bundleName && bundleName.length > 0 ? bundleName : undefined,
    assignTarget,
    ...(assignResources.length > 0 ? { assignResources } : {}),
  };
}

/**
 * The AI's assign target as the scope draft the "Applies to" control shows before the group is
 * created: an "all…" target is "All" (the rules' kinds decide which shapes that reaches), a
 * "specific" target with resources is those resources. Anything else keeps `current`.
 */
export function scopeDraftFromAiMeta(
  current: RuleGroupScopeDraft,
  meta: AiApplyMeta | undefined,
  shapes?: ReadonlyArray<ScopeCanvasShape>
): RuleGroupScopeDraft {
  const target = meta?.assignTarget;
  if (!target) return current;
  if (target !== "specific") return { ...current, mode: "all" };
  const ids = meta?.assignResources ?? [];
  if (ids.length === 0) return current;
  const details = resourceDetailsFromShapes(shapes ?? []);
  return {
    mode: "specific",
    resources: ids.map((externalId) => ({ externalId, ...details.get(externalId) })),
    unlinkedShapeKeys: [],
  };
}
