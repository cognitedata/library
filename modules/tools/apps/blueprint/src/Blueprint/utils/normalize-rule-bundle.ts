import type { RuleBundle } from "@/Blueprint/typings";

/** `RuleBundle` with optional flag fields materialized to their runtime defaults. */
export type NormalizedRuleBundle = RuleBundle & {
  description: string;
  bulkApply: boolean;
  enabled: boolean;
  displayOrder: number;
  isGlobal: boolean;
};

/**
 * Fills default values for optional `RuleBundle` flags so callers do not repeat `??` guards.
 */
export function normalizeRuleBundle(raw: RuleBundle): NormalizedRuleBundle {
  return {
    ...raw,
    description: raw.description ?? "",
    // Match DMS + blueprint-dms.service load/save: omit/false → off; undefined → on.
    bulkApply: raw.bulkApply !== false,
    enabled: raw.enabled ?? true,
    displayOrder: raw.displayOrder ?? 0,
    isGlobal: raw.isGlobal ?? false,
  };
}
