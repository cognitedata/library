import type { ConfiguredLinkRunDto, DimensionId, ExclusionRuleGroupDto, ExclusionRulesDto } from '../../types';
import { ALL_DIMENSION_IDS } from '../dimension/dimensionIds';

/** The rules a result was measured under: how many were applied, and where they came from. A skipped rule is not counted. */
export type RuleSummary = { applied: number; deployment: number; file: number; unknown: number };

export type LastRunLink = { property: string; measuredAt: string };

/** The links of one view of one model, with when each was measured. */
export type LastRunView = { model: string; view: string; links: LastRunLink[] };

export type LastRuns = {
  /** Every dimension, in the order of the dashboard, with the time of the run it is current as of, or null if none measured it. */
  dimensions: { id: DimensionId; measuredAt: string | null; rules: RuleSummary }[];
  configured: {
    /** The time of the newest run that measured any configured link; null when none was measured. */
    latestAt: string | null;
    /** The links the newest run measured. */
    current: LastRunView[];
    /** The links whose current run is an earlier one: not in the newest configured run, which does not say they were removed. */
    older: LastRunView[];
    /** The rules the runs behind the configured links used. */
    rules: RuleSummary;
  };
};

function byView(links: readonly ConfiguredLinkRunDto[]): LastRunView[] {
  const views = new Map<string, LastRunView>();
  for (const link of links) {
    const key = `${link.model}\n${link.view}`;
    const held = views.get(key) ?? { model: link.model, view: link.view, links: [] };
    held.links.push({ property: link.property, measuredAt: link.measuredAt });
    views.set(key, held);
  }
  return [...views.values()]
    .map((view) => ({ ...view, links: [...view.links].sort((a, b) => a.property.localeCompare(b.property)) }))
    .sort((a, b) => a.model.localeCompare(b.model) || a.view.localeCompare(b.view));
}

function summary(groups: readonly ExclusionRuleGroupDto[]): RuleSummary {
  const applied = groups.flatMap((group) => group.rules).filter((rule) => rule.status === 'applied');
  return {
    applied: applied.length,
    deployment: applied.filter((rule) => rule.source === 'deployment').length,
    file: applied.filter((rule) => rule.source === 'file').length,
    unknown: applied.filter((rule) => rule.source === null).length,
  };
}

/** What the Last runs panel shows: when each result was measured, and which configured links the newest run left out. */
export function buildLastRuns(
  dimensionRuns: Partial<Record<DimensionId, string>> | undefined,
  links: readonly ConfiguredLinkRunDto[],
  rules?: ExclusionRulesDto
): LastRuns {
  const groups = rules?.groups ?? [];
  const newest = links.reduce<number | null>((held, link) => {
    const at = Date.parse(link.measuredAt);
    if (!Number.isFinite(at)) {
      return held; // a time that cannot be read is never the newest
    }
    return held === null || at > held ? at : held;
  }, null);
  const isNewest = (link: ConfiguredLinkRunDto) => Date.parse(link.measuredAt) === newest;
  const latest = links.find(isNewest);
  return {
    dimensions: ALL_DIMENSION_IDS.map((id) => ({
      id,
      measuredAt: dimensionRuns?.[id] ?? null,
      rules: summary(groups.filter((group) => group.dimensionIds.includes(id))),
    })),
    configured: {
      latestAt: latest?.measuredAt ?? null,
      current: byView(links.filter(isNewest)),
      older: byView(links.filter((link) => !isNewest(link))),
      rules: summary(groups.filter((group) => group.configured)),
    },
  };
}
