import type { PropertyBinding, RuleGroup, RuleOutput } from "@/Blueprint/typings";

export type RelationBadgeConfig = {
  icon: "briefcase" | "bell" | "flag" | "warning";
  count?: number;
  showCount?: boolean;
  fill: string;
};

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
