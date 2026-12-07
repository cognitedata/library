import type { DimensionId, ExclusionRuleDto, ExclusionRuleGroupDto, ExclusionRulesDto } from '../../types';

import type { ExclusionRow, ExclusionRuleRow } from './metricRows';

/** What one run said about its rules, the dimensions it is the current run of, and whether it is current for configured links. */
export type RunRules = {
  dimensions: readonly DimensionId[];
  /** The run is the current run of some configured links. */
  configured?: boolean;
  rules: readonly ExclusionRuleRow[];
  exclusions: readonly ExclusionRow[];
};

/**
 * The dimension that counts each kind of entity first. An asset is counted in three dimensions, so a rule's excluded
 * entities are its rows in this one: in the others the same assets are counted again. A view of the config file is in
 * none of them.
 */
const HOME_DIMENSION: Readonly<Record<string, DimensionId>> = {
  assets: 'asset-hierarchy',
  equipment: 'equipment-asset',
  timeSeries: 'time-series',
  files: 'files',
  objects3d: 'model-3d',
  workOrders: 'maintenance',
  notifications: 'maintenance',
  annotations: 'file-annotation',
};

function excludedBy(rule: ExclusionRuleRow, run: RunRules): number | null {
  const named = rule.kind ?? rule.appliesTo;
  const home = named === null ? undefined : HOME_DIMENSION[named];
  if (rule.status !== 'applied' || home === undefined || !run.dimensions.includes(home)) {
    return null;
  }
  const category = `rule:${rule.label}`;
  return run.exclusions
    .filter((row) => row.dimensionId === home && row.exclusionCategory === category)
    .reduce((total, row) => total + row.excludedCount, 0);
}

/**
 * A run with entities excluded under `rule:` categories but no rule rows. Its rows were written before the rules'
 * (the stream reads are not ordered), so its rules are unknown, which is not the same as having none.
 */
function excludedUnderUnknownRules(run: RunRules): boolean {
  return run.rules.length === 0 && run.exclusions.some((row) => row.exclusionCategory.startsWith('rule:'));
}

/** What the rules say, whatever their order and whatever was skipped: two runs with the same content used the same rules. */
function contentKey(rules: readonly ExclusionRuleRow[]): string {
  return JSON.stringify(
    rules
      .filter((rule) => rule.status === 'applied')
      .map((rule) => [rule.label, rule.appliesTo, rule.field, rule.operator, rule.valueKey])
      .map((parts) => JSON.stringify(parts))
      .sort()
  );
}

function toDto(rule: ExclusionRuleRow, excluded: number | null): ExclusionRuleDto {
  return {
    label: rule.label,
    appliesTo: rule.appliesTo,
    field: rule.field,
    operator: rule.operator,
    value: rule.value,
    status: rule.status,
    reason: rule.reason,
    source: rule.source,
    excluded,
    matchedNothing: rule.status === 'applied' && excluded === 0,
  };
}

/** Counts of the same rule in several runs of one group: only the run that is current for its dimension knows one. */
function mergedCount(counts: readonly (number | null)[]): number | null {
  const known = counts.filter((count): count is number => count !== null);
  return known.length === 0 ? null : known.reduce((total, count) => total + count, 0);
}

/**
 * The rules the current runs used, one group for each set of rules. Where dimensions' current runs used different
 * sets, `differs` says so, so that a figure is not read as measured under rules it was not.
 */
export function buildRuleGroups(allRuns: readonly RunRules[]): ExclusionRulesDto {
  const incomplete = allRuns.some(excludedUnderUnknownRules);
  // a run whose rule rows are missing says nothing of its rules: it is left out, not shown as "no rules"
  const runs = allRuns.filter((run) => !excludedUnderUnknownRules(run));
  if (runs.every((run) => run.rules.length === 0)) {
    return { groups: [], differs: false, incomplete };
  }
  const byContent = new Map<string, RunRules[]>();
  for (const run of runs) {
    const key = contentKey(run.rules);
    byContent.set(key, [...(byContent.get(key) ?? []), run]);
  }
  const groups = [...byContent.values()].map((members): ExclusionRuleGroupDto => {
    const [first] = members;
    return {
      dimensionIds: members.flatMap((run) => [...run.dimensions]),
      configured: members.some((run) => run.configured === true),
      rules: (first?.rules ?? []).map((rule) =>
        toDto(
          rule,
          mergedCount(
            members.map((run) => {
              const same = run.rules.find((other) => other.label === rule.label && other.status === rule.status);
              return same === undefined ? null : excludedBy(same, run);
            })
          )
        )
      ),
    };
  });
  return { groups, differs: groups.length > 1, incomplete };
}
