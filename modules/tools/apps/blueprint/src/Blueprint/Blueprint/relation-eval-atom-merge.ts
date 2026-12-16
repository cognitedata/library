import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import { isRuleGroupEffectivelyOff } from "@/Blueprint/utils/rule-toggle-utils";

export type ShapeEvalRow = {
  shapeKey: string;
  output: RuleOutput[];
  errors: string[];
};

function isRelationOverlaySegment(o: RuleOutput): boolean {
  return o.relationCount != null || o.relationError != null;
}

/** Group is on and not suppressed by an all-disabled containing bundle. */
export function isGroupEffectivelyEnabled(
  groupId: string,
  blueprint: BlueprintDefinition | undefined
): boolean {
  if (!blueprint) return true;
  const group = blueprint.ruleGroups?.find((g) => g.id === groupId);
  return group != null && !isRuleGroupEffectivelyOff(group, blueprint.ruleBundles);
}

/** Enabled rule group ids from the current rule graph (toggle snapshot or Recoil). */
export function getEffectiveEnabledRuleGroupIds(
  blueprint: BlueprintDefinition | undefined
): Set<string> | undefined {
  if (!blueprint?.ruleGroups?.length) return undefined;
  const ids = new Set<string>();
  for (const g of blueprint.ruleGroups) {
    if (isGroupEffectivelyEnabled(g.id, blueprint)) ids.add(g.id);
  }
  return ids;
}

/** Drop eval segments for disabled or bundle-suppressed groups. */
export function pruneEvalRowToEnabledGroups(
  row: ShapeEvalRow,
  enabledGroupIds: Set<string> | undefined
): ShapeEvalRow {
  if (!enabledGroupIds) return row;
  const output = row.output.filter((o) => !o.id || enabledGroupIds.has(o.id));
  return output.length === row.output.length ? row : { ...row, output };
}

/** Merge relation badge outputs into an eval row while preserving scalar rule segments. */
export function mergeRelationOutputsIntoEvalRow(
  existing: ShapeEvalRow,
  relationOutputs: RuleOutput[]
): ShapeEvalRow {
  const scalarOutputs = existing.output.filter((o) => !isRelationOverlaySegment(o));
  return { ...existing, output: [...scalarOutputs, ...relationOutputs] };
}

/**
 * Apply a fresh eval output array while preserving relation badge fields from the prior row.
 * Eval replaces segments by group id; badge-only relationCount/fill must survive that pass.
 */
export function mergeEvalOutputsPreservingRelationFields(
  existing: ShapeEvalRow | undefined,
  evalOutput: RuleOutput[],
  enabledGroupIds?: Set<string>
): RuleOutput[] {
  if (!existing?.output?.length) return evalOutput;

  const priorByGroupId = new Map<string, RuleOutput>();
  for (const o of existing.output) {
    if (o.id && isRelationOverlaySegment(o)) {
      priorByGroupId.set(o.id, o);
    }
  }
  if (priorByGroupId.size === 0) return evalOutput;

  const merged = evalOutput.map((seg) => {
    if (!seg.id) return seg;
    const prior = priorByGroupId.get(seg.id);
    if (!prior) return seg;
    return {
      ...seg,
      relationCount: seg.relationCount ?? prior.relationCount,
      relationError: seg.relationError ?? prior.relationError,
      fill: seg.fill ?? prior.fill,
    };
  });

  const evalGroupIds = new Set(merged.map((o) => o.id).filter(Boolean) as string[]);
  const badgeOnly = existing.output.filter(
    (o) =>
      o.id &&
      !evalGroupIds.has(o.id) &&
      isRelationOverlaySegment(o) &&
      (!enabledGroupIds || enabledGroupIds.has(o.id))
  );
  return badgeOnly.length > 0 ? [...merged, ...badgeOnly] : merged;
}

/** Merge a batch eval callback into the atom and prune disabled groups on all rows. */
export function mergeEvalRowsFromBatchOutput(
  prev: ShapeEvalRow[] | undefined,
  batchOutputs: Record<string, RuleOutput[]>,
  blueprint: BlueprintDefinition | undefined
): ShapeEvalRow[] {
  const enabledGroupIds = getEffectiveEnabledRuleGroupIds(blueprint);
  const map = new Map((prev ?? []).map((row) => [row.shapeKey, row]));
  for (const [shapeKey, output] of Object.entries(batchOutputs)) {
    const existing = map.get(shapeKey);
    const mergedOutput = mergeEvalOutputsPreservingRelationFields(
      existing,
      output,
      enabledGroupIds
    );
    map.set(shapeKey, {
      shapeKey,
      output: mergedOutput,
      errors: existing?.errors ?? [],
    });
  }
  for (const [shapeKey, row] of map) {
    map.set(shapeKey, pruneEvalRowToEnabledGroups(row, enabledGroupIds));
  }
  return [...map.values()];
}

/** Merge a full eval pass into the atom without wiping relation overlay fields. */
export function mergeEvalRowsForSidebarPublish(
  prev: ShapeEvalRow[] | undefined,
  evalRows: ShapeEvalRow[],
  blueprint?: BlueprintDefinition
): ShapeEvalRow[] {
  const prevByKey = new Map((prev ?? []).map((r) => [r.shapeKey, r]));
  const evalByKey = new Map(evalRows.map((r) => [r.shapeKey, r]));
  const enabledGroupIds = getEffectiveEnabledRuleGroupIds(blueprint);
  const keys = new Set([...prevByKey.keys(), ...evalByKey.keys()]);
  const merged: ShapeEvalRow[] = [];
  for (const shapeKey of keys) {
    const evalRow = evalByKey.get(shapeKey);
    const prevRow = prevByKey.get(shapeKey);
    if (evalRow) {
      merged.push(
        pruneEvalRowToEnabledGroups(
          {
            shapeKey,
            output: mergeEvalOutputsPreservingRelationFields(
              prevRow,
              evalRow.output,
              enabledGroupIds
            ),
            errors: evalRow.errors?.length ? evalRow.errors : (prevRow?.errors ?? []),
          },
          enabledGroupIds
        )
      );
    } else if (prevRow) {
      merged.push(pruneEvalRowToEnabledGroups(prevRow, enabledGroupIds));
    }
  }
  return merged;
}

/** Returns true when outputs changed since the last write for this shapeKey. */
export function shouldEmitBadgeOutputsUpdate(
  lastWritten: Map<string, string>,
  shapeKey: string,
  outputs: RuleOutput[]
): boolean {
  const sig = JSON.stringify(outputs);
  if (lastWritten.get(shapeKey) === sig) return false;
  lastWritten.set(shapeKey, sig);
  return true;
}
