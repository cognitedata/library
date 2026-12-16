export type PropertyCategory =
  | "scalar"
  | "direct_relation"
  | "reverse_direct"
  | "edge_relation"
  | "unknown";

export function categorizeViewProperty(def: unknown): PropertyCategory {
  if (!def || typeof def !== "object") return "unknown";

  const d = def as Record<string, unknown>;

  if (
    d.connectionType === "single_reverse_direct_relation" ||
    d.connectionType === "multi_reverse_direct_relation"
  ) {
    return "reverse_direct";
  }

  if (
    d.connectionType === "single_edge_connection" ||
    d.connectionType === "multi_edge_connection"
  ) {
    return "edge_relation";
  }

  if (typeof d.type === "object" && d.type !== null) {
    const t = d.type as Record<string, unknown>;
    if (t.type === "direct") {
      return "direct_relation";
    }
  }

  if (d.type === "direct") return "direct_relation";
  if (d.reverse || d.reverseOf) return "reverse_direct";

  return "scalar";
}

export function isRelationPropertyCategory(category: PropertyCategory): boolean {
  return (
    category === "direct_relation" || category === "reverse_direct" || category === "edge_relation"
  );
}

/**
 * Can a card list this property as a field? Direct relations can (the card shows the target's
 * name or external id); reverse relations and edges hold no value on the instance itself.
 */
export function isListableCardPropertyCategory(category: PropertyCategory): boolean {
  return category !== "reverse_direct" && category !== "edge_relation";
}

/** Edge relations are not rule-configurable yet — hide from rule property pickers. */
export function isRuleSelectableViewProperty(category: PropertyCategory): boolean {
  return category !== "edge_relation";
}

/** Relation properties that can drive rule auto-pivot (reverse/direct only). */
export function isRuleConfigurableRelationCategory(category: PropertyCategory): boolean {
  return category === "direct_relation" || category === "reverse_direct";
}
