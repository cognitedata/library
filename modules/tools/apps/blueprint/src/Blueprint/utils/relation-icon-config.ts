import type { RelationBadgeConfig } from "@/Blueprint/components/RelationIconBadge";
import type { PropertyBinding, RuleGroup, RuleOutput } from "@/Blueprint/typings";

/**
 * Build group-id → property bindings map for canvas badge rendering.
 * Rule eval outputs use rule group id as `RuleOutput.id`.
 */
export function buildPropertyBindingsByGroupId(
  ruleGroups: RuleGroup[] | undefined
): Map<string, PropertyBinding[]> {
  const map = new Map<string, PropertyBinding[]>();
  for (const group of ruleGroups ?? []) {
    const bindings = (group.rules ?? []).flatMap((r) => r.propertyBinding ?? []);
    if (bindings.length > 0) {
      map.set(group.id, bindings);
    }
  }
  return map;
}

/**
 * Prefer live blueprint relation bindings when eval-time bindings are stale (e.g. after persist
 * before a re-eval pass).
 */
export function resolvePropertyBindingsForBadges(
  evalBindings: Map<string, PropertyBinding[]> | undefined,
  ruleGroups: RuleGroup[] | undefined
): Map<string, PropertyBinding[]> {
  const fromBlueprint = buildPropertyBindingsByGroupId(ruleGroups);
  if (!evalBindings?.size) return fromBlueprint;
  const merged = new Map(evalBindings);
  for (const [groupId, blueprintBinds] of fromBlueprint) {
    const blueprintHasRelation = blueprintBinds.some((b) => b.relationType === "reverse_direct");
    if (!blueprintHasRelation) continue;
    const evalBinds = merged.get(groupId);
    const evalHasRelation = evalBinds?.some((b) => b.relationType === "reverse_direct");
    if (!evalHasRelation) {
      merged.set(groupId, blueprintBinds);
    }
  }
  return merged;
}

/**
 * Extract relation badge configuration from a fired rule output.
 * Returns config if the rule has relation outputs, undefined otherwise.
 */
export function extractRelationBadgeConfig(
  output: RuleOutput | undefined,
  propertyBinding: PropertyBinding[] | undefined
): RelationBadgeConfig | undefined {
  if (!output || !propertyBinding) return undefined;

  // Find a relation binding in the property bindings
  const relationBinding = propertyBinding.find((b) => b.relationType === "reverse_direct");
  if (!relationBinding) return undefined;

  // If there's a relation error, show warning icon
  if (output.relationError) {
    return {
      icon: "warning",
      fill: "#f87171",
      showCount: false,
    };
  }

  // Overlay badges show neutral grey unless the rule expression fired (fill present on output).
  const fill = output.fill || "#94a3b8";
  const icon = inferIconFromContext(relationBinding.property);

  return {
    icon,
    fill,
    showCount: true,
    count: extractCountFromOutput(output),
  };
}

/**
 * Infer which icon to display based on the relation property name.
 */
function inferIconFromContext(propertyName: string): "briefcase" | "bell" | "flag" | "warning" {
  const lower = propertyName.toLowerCase();

  if (
    lower.includes("work") ||
    lower.includes("order") ||
    lower.includes("task") ||
    lower.includes("activit") ||
    lower.includes("mainten")
  )
    return "briefcase";
  if (lower.includes("notif") || lower.includes("alert")) return "bell";
  if (lower.includes("flag") || lower.includes("issue")) return "flag";

  // "warning" is reserved for error states — default to briefcase for unknown relation types
  return "briefcase";
}

/**
 * Extract the aggregation count from the rule output.
 * The count is typically in the context as "{property}_count", but we need to
 * infer it from the fill/expression firing.
 */
function extractCountFromOutput(output: RuleOutput): number {
  if (typeof output.relationCount === "number" && Number.isFinite(output.relationCount)) {
    return output.relationCount;
  }
  if (output.fill && !output.error && !output.relationError) {
    return 1;
  }
  return 0;
}

/**
 * Group relation outputs by rule group for display.
 * Multiple relation rules on the same shape should stack icons.
 */
export function groupRelationOutputsByRuleGroup(
  outputs: RuleOutput[] | undefined,
  propertyBindingsByRuleId: Map<string, PropertyBinding[]>
): Map<string, RelationBadgeConfig> {
  const configs = new Map<string, RelationBadgeConfig>();

  if (!outputs) return configs;

  for (const output of outputs) {
    if (!output.id) continue;

    const bindings = propertyBindingsByRuleId.get(output.id);
    const config = extractRelationBadgeConfig(output, bindings);

    if (config) {
      configs.set(output.id, config);
    }
  }

  return configs;
}

/**
 * Filter for rule outputs that have relation bindings.
 */
export function filterRelationRuleOutputs(
  outputs: RuleOutput[] | undefined,
  propertyBindingsByRuleId: Map<string, PropertyBinding[]>
): Array<{ id: string; output: RuleOutput; binding: PropertyBinding }> {
  if (!outputs) return [];

  const seenGroupIds = new Set<string>();

  return outputs
    .filter((o) => o.id)
    .map((o) => {
      const bindings = propertyBindingsByRuleId.get(o.id!);
      const relationBinding = bindings?.find((b) => b.relationType === "reverse_direct");
      if (relationBinding) {
        return { id: o.id!, output: o, binding: relationBinding };
      }
      // Eval may include relationError before React blueprint prop catches up — synthesize binding.
      if (o.relationError) {
        const synthetic: PropertyBinding = {
          space: "",
          view: o.relationError.view,
          version: "v1",
          property: o.relationError.linkProperty,
          extractor: "CURRENT_VALUE",
          relationType: "reverse_direct",
          relationView: {
            space: "",
            externalId: o.relationError.view,
            version: "v1",
          },
          relationLinkProperty: o.relationError.linkProperty,
        };
        return { id: o.id!, output: o, binding: synthetic };
      }
      return null;
    })
    .filter((entry): entry is { id: string; output: RuleOutput; binding: PropertyBinding } => {
      if (!entry) return false;
      if (seenGroupIds.has(entry.id)) return false;
      seenGroupIds.add(entry.id);
      return true;
    });
}
