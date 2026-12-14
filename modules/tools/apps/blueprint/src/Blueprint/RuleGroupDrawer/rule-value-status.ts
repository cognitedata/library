import type { PropertyBinding, RuleGroup } from "@/Blueprint/typings";
import { type ViewKinds, rulesForKind } from "@/Blueprint/utils/rule-targeting";
import { bindingValueKey, humanize } from "@/utils/cdf/data-sources/resolve-binding";
import type { ResourceKind } from "@/utils/cdf/data-sources/view-kind";
import { atom } from "recoil";

/**
 * Why a rule paints nothing on some shapes, as evaluation found out. `retrying`: a read failed and
 * is being tried again. `noValue`: the reads worked but the assets hold no value for the property.
 */
export type RuleValueStatus = {
  state: "retrying" | "noValue";
  property: string;
  displayName?: string;
  /** Shapes affected. */
  shapeCount: number;
  /** Shapes the rule runs on. */
  totalShapes: number;
};

export type RuleValueStatusByRule = Record<string, RuleValueStatus>;

/** Written by the rule evaluation, read by the rule rows' notes (keyed by rule id). */
export const ruleValueStatusAtom = atom<RuleValueStatusByRule>({
  key: "ruleValueStatus",
  default: {},
});

/** What a fetch recorded for its shapes; every field per shape, keyed by `bindingValueKey`. */
export type RuleValueFetchRecord = {
  propertyBindingsByShape?: Record<string, Record<string, unknown>>;
  /** Keys the fetch asked for (and could read: a failed read is not listed). */
  requestedByShape?: Record<string, string[]>;
  /** Keys whose read failed and is being retried. */
  incompleteByShape?: Record<string, string[]>;
};

export type RuleValueAnalysisInput = {
  ruleGroups: ReadonlyArray<RuleGroup>;
  shapeKeys: Iterable<string>;
  linkedRefs: ReadonlyMap<string, { resourceType: ResourceKind }> | null | undefined;
  kinds: ViewKinds;
  groupIdsForShape: (shapeKey: string) => string[];
  isGroupOff: (group: RuleGroup) => boolean;
  data: RuleValueFetchRecord | null | undefined;
  displayNameFor?: (binding: PropertyBinding) => string | undefined;
};

export type RuleValueAnalysis = {
  /** Per shape, the values an enabled group needs that the data neither requested nor holds. */
  missing: Map<string, string[]>;
  status: RuleValueStatusByRule;
};

type Tally = {
  property: string;
  displayName?: string;
  retrying: number;
  noValue: number;
};

/**
 * Compares what the enabled groups need per shape with what the fetch asked for (and holds).
 * `missing` is the self-heal signal: a value nobody ever asked for. `status` is what to tell the
 * user per rule. Data without a request record (`requestedByShape` absent) says nothing is missing.
 */
export function analyzeRuleValues(input: RuleValueAnalysisInput): RuleValueAnalysis {
  const { ruleGroups, linkedRefs, kinds, data } = input;
  const missing = new Map<string, string[]>();
  const status: RuleValueStatusByRule = {};
  if (!data || !linkedRefs) return { missing, status };
  const requestedByShape = data.requestedByShape;
  const groupById = new Map(ruleGroups.map((group) => [group.id, group]));
  const totals = new Map<string, number>();
  const tallies = new Map<string, Map<string, Tally>>();

  for (const shapeKey of input.shapeKeys) {
    const ref = linkedRefs.get(shapeKey);
    if (!ref) continue;
    const requested = requestedByShape ? new Set(requestedByShape[shapeKey] ?? []) : undefined;
    const incomplete = new Set(data.incompleteByShape?.[shapeKey] ?? []);
    const values = data.propertyBindingsByShape?.[shapeKey];
    for (const groupId of input.groupIdsForShape(shapeKey)) {
      const group = groupById.get(groupId);
      if (!group || input.isGroupOff(group)) continue;
      for (const rule of rulesForKind(group, ref.resourceType, kinds)) {
        if (rule.enabled === false) continue;
        let counted = false;
        for (const binding of rule.propertyBinding ?? []) {
          if (binding.relationType === "reverse_direct" || !binding.property?.trim()) continue;
          if (!counted) {
            totals.set(rule.id, (totals.get(rule.id) ?? 0) + 1);
            counted = true;
          }
          const key = bindingValueKey(binding);
          const hasValue = values?.[key] !== undefined;
          let kind: "retrying" | "noValue" | undefined;
          if (incomplete.has(key)) {
            kind = hasValue ? undefined : "retrying";
          } else if (!hasValue) {
            if (requested && !requested.has(key)) {
              const list = missing.get(shapeKey) ?? [];
              if (!list.includes(key)) list.push(key);
              missing.set(shapeKey, list);
            } else if (requested) {
              kind = "noValue";
            }
          }
          if (!kind) continue;
          const perRule = tallies.get(rule.id) ?? new Map<string, Tally>();
          const tally = perRule.get(key) ?? {
            property: binding.property,
            displayName: input.displayNameFor?.(binding),
            retrying: 0,
            noValue: 0,
          };
          tally[kind] += 1;
          perRule.set(key, tally);
          tallies.set(rule.id, perRule);
        }
      }
    }
  }

  for (const [ruleId, perRule] of tallies) {
    const totalShapes = totals.get(ruleId) ?? 0;
    const all = [...perRule.values()];
    const retrying = all.filter((t) => t.retrying > 0).sort((a, b) => b.retrying - a.retrying)[0];
    if (retrying) {
      status[ruleId] = {
        state: "retrying",
        property: retrying.property,
        ...(retrying.displayName ? { displayName: retrying.displayName } : {}),
        shapeCount: retrying.retrying,
        totalShapes,
      };
      continue;
    }
    const none = all.filter((t) => t.noValue > 0).sort((a, b) => b.noValue - a.noValue)[0];
    if (none) {
      status[ruleId] = {
        state: "noValue",
        property: none.property,
        ...(none.displayName ? { displayName: none.displayName } : {}),
        shapeCount: none.noValue,
        totalShapes,
      };
    }
  }
  return { missing, status };
}

/** Stable text of a status map, to write the atom only when something changed. */
export function ruleValueStatusSignature(status: RuleValueStatusByRule): string {
  return Object.keys(status)
    .sort()
    .map((id) => {
      const s = status[id];
      return `${id}|${s.state}|${s.property}|${s.shapeCount}|${s.totalShapes}`;
    })
    .join(";");
}

/** The note's wording for a status (property by display name, else humanized). */
export function ruleValueStatusText(status: RuleValueStatus): string {
  const label = status.displayName?.trim() || humanize(status.property);
  const shapes = (n: number) => `${n} ${n === 1 ? "shape" : "shapes"}`;
  return status.state === "retrying"
    ? `Couldn't read ${label} for ${shapes(status.shapeCount)}. Retrying…`
    : `No ${label} value on ${status.shapeCount} of ${status.totalShapes} shapes`;
}

/** Union of two per-shape key lists maps (`next` wins on nothing: lists are merged). */
export function mergeKeyLists(
  prior: Record<string, string[]> | undefined,
  next: Record<string, string[]>
): Record<string, string[]> {
  const merged: Record<string, string[]> = { ...(prior ?? {}) };
  for (const [shapeKey, keys] of Object.entries(next)) {
    merged[shapeKey] = [...new Set([...(merged[shapeKey] ?? []), ...keys])];
  }
  return merged;
}
