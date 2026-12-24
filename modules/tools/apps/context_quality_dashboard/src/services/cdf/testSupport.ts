import type { PropertyBag, RecordsClient, RecordsPage, RecordsQuery } from './recordsClient';

/**
 * In-memory records client: exact-match filtering with an optional page limit to exercise truncation. `writtenAt` says
 * when a row was written (epoch milliseconds), for a query that asks for a span of time; a row without it is always in.
 */
export class FakeRecordsClient implements RecordsClient {
  readonly queries: RecordsQuery[] = [];
  private readonly rows: readonly PropertyBag[];
  private readonly pageLimit: number;
  private readonly writtenAt: ((row: PropertyBag, index: number) => number) | undefined;

  constructor(
    rows: readonly PropertyBag[],
    pageLimit = Number.POSITIVE_INFINITY,
    writtenAt?: (row: PropertyBag, index: number) => number
  ) {
    this.rows = rows;
    this.pageLimit = pageLimit;
    this.writtenAt = writtenAt;
  }

  private inSpan(at: number, span: { fromMs: number; toMs: number }): boolean {
    return at >= span.fromMs && at < span.toMs;
  }

  async query(query: RecordsQuery): Promise<RecordsPage> {
    this.queries.push(query);
    const span = query.updatedBetween;
    const matches = this.rows.filter(
      (row, index) =>
        Object.entries(query.equals).every(([property, value]) => row[property] === value) &&
        (query.absent ?? []).every((property) => row[property] === undefined) &&
        (span === undefined || this.writtenAt === undefined || this.inSpan(this.writtenAt(row, index), span))
    );
    const limit = Math.min(query.limit ?? Number.POSITIVE_INFINITY, this.pageLimit);
    return {
      rows: matches.slice(0, limit),
      truncated: matches.length >= limit,
    };
  }
}

export const RUN_OLD = 'run-old';
export const RUN_NEW = 'run-new';
export const RUN_INCOMPLETE = 'run-incomplete';

export function runRow(
  runId: string,
  runTimestamp: string,
  status = 'complete',
  extra: Partial<Record<string, string | number>> = {}
): PropertyBag {
  return { rowKind: 'run', runId, runTimestamp, status, ...extra };
}

type AggregateInput = {
  runId?: string;
  runTimestamp?: string;
  metricId: string;
  dimensionId: string;
  facilityId?: string;
  divisionId?: string;
  disciplineId?: string;
  ownerId?: string;
  /** A number is written as the row's tier; `null` writes no tier, as the backend does for an untiered row. */
  tier?: number | null;
  subKey?: string;
  eligible: number;
  passing: number;
  valueSum?: number;
  notApplicable?: boolean;
};

export function aggregateRow(input: AggregateInput): PropertyBag {
  return {
    rowKind: 'aggregate',
    runId: input.runId ?? RUN_NEW,
    runTimestamp: input.runTimestamp ?? '2026-10-12T06:00:00.000Z',
    metricId: input.metricId,
    dimensionId: input.dimensionId,
    reportingUnitId: `unit-${input.facilityId ?? 'x'}`,
    facilityId: input.facilityId,
    divisionId: input.divisionId,
    disciplineId: input.disciplineId,
    ownerId: input.ownerId,
    tier: input.tier === undefined ? 1 : (input.tier ?? undefined),
    subKey: input.subKey,
    eligibleCount: input.eligible,
    passingCount: input.passing,
    issueCount: input.eligible - input.passing,
    valueSum: input.valueSum,
    notApplicable: input.notApplicable === true ? true : undefined,
  };
}

/** The unit-grain row the backend writes for a metric with nothing eligible: counts of 0, `notApplicable`, no tier. */
export function notApplicableRow(metricId: string, dimensionId: string, extra: Partial<AggregateInput> = {}): PropertyBag {
  return aggregateRow({ metricId, dimensionId, tier: null, eligible: 0, passing: 0, notApplicable: true, ...extra });
}

export function drilldownRow(
  metricId: string,
  dimensionId: string,
  entityId: string,
  extra: Partial<Record<string, string | number>> = {}
): PropertyBag {
  return {
    rowKind: 'drilldown',
    runId: RUN_NEW,
    runTimestamp: '2026-10-12T06:00:00.000Z',
    metricId,
    dimensionId,
    entityId,
    entityLabel: `Label ${entityId}`,
    detail: 'detail text',
    facilityId: 'north',
    ownerId: 'sap-steward',
    tier: 1,
    ...extra,
  };
}

export function exclusionRow(
  dimensionId: string,
  exclusionCategory: string,
  excludedCount: number,
  facilityId = 'north'
): PropertyBag {
  return { rowKind: 'exclusion', runId: RUN_NEW, dimensionId, exclusionCategory, excludedCount, facilityId };
}

type ClassificationInput = {
  kind: string;
  id: string;
  name?: string;
  facilityId?: string;
  divisionId?: string;
  disciplineId?: string;
  ownerId?: string;
  tier?: number;
  eligible: number;
  passing: number;
};

export function classificationRow(input: ClassificationInput): PropertyBag {
  return {
    rowKind: 'classification',
    runId: RUN_NEW,
    runTimestamp: '2026-10-12T06:00:00.000Z',
    classificationKind: input.kind,
    classificationId: input.id,
    classificationName: input.name ?? input.id,
    dimensionId: 'asset-hierarchy',
    reportingUnitId: `unit-${input.facilityId ?? 'x'}`,
    facilityId: input.facilityId,
    divisionId: input.divisionId,
    disciplineId: input.disciplineId,
    ownerId: input.ownerId,
    tier: input.tier ?? 1,
    eligibleCount: input.eligible,
    passingCount: input.passing,
    issueCount: input.eligible - input.passing,
  };
}

/** A drill-down row the backend wrote without a tier. */
export function untieredDrilldownRow(...args: Parameters<typeof drilldownRow>): PropertyBag {
  return Object.fromEntries(Object.entries(drilldownRow(...args)).filter(([key]) => key !== 'tier'));
}

type ExtraLinkInput = {
  model?: string;
  view: string;
  property: string;
  facilityId?: string;
  eligible: number;
  passing: number;
  notApplicable?: boolean;
};

/** A row for a metric the user named in the config file: the property is the metric, the model and view the dimension. */
export function extraLinkRow(input: ExtraLinkInput): PropertyBag {
  return {
    rowKind: 'extraLink',
    runId: RUN_NEW,
    runTimestamp: '2026-10-12T06:00:00.000Z',
    metricId: input.property,
    dimensionId: `${input.model ?? 'cdf_cdm:CogniteCore:v1'}/${input.view}`,
    reportingUnitId: input.facilityId ?? 'north',
    facilityId: input.facilityId ?? 'north',
    eligibleCount: input.eligible,
    passingCount: input.passing,
    issueCount: input.eligible - input.passing,
    notApplicable: input.notApplicable === true ? true : undefined,
  };
}

type ExtraLinkGapInput = {
  model?: string;
  view: string;
  property: string;
  facilityId?: string;
  entityId: string;
  entityLabel?: string;
};

/** An instance of a configured view whose link is not set. */
export function locationRow(id: string, name: string, facilityIds: string[], parent?: string): PropertyBag {
  return {
    rowKind: 'location',
    runId: RUN_NEW,
    runTimestamp: '2026-10-12T06:00:00.000Z',
    entityId: id,
    entityLabel: name,
    ...(parent === undefined ? {} : { detail: parent }),
    cellsJson: JSON.stringify({ facilityIds, spaces: facilityIds.map((facility) => `sp_${facility}`) }),
  };
}

export function extraLinkGapRow(input: ExtraLinkGapInput): PropertyBag {
  return {
    rowKind: 'extraLinkGap',
    runId: RUN_NEW,
    runTimestamp: '2026-10-12T06:00:00.000Z',
    metricId: input.property,
    dimensionId: `${input.model ?? 'cdf_cdm:CogniteCore:v1'}/${input.view}`,
    reportingUnitId: input.facilityId ?? 'north',
    facilityId: input.facilityId ?? 'north',
    entityId: input.entityId,
    entityLabel: input.entityLabel ?? input.entityId,
    detail: 'link not set',
  };
}

type RuleRowInput = {
  label: string;
  appliesTo?: string;
  field?: string;
  operator?: string;
  value?: unknown;
  status?: 'applied' | 'skipped';
  code?: string;
  reason?: string;
  runId?: string;
  /** The kind the function resolved the rule to. */
  kind?: string;
  /** Where the rule came from: the deployment or the config file. */
  source?: string;
};

/** An `exclusionRule` row as the function writes it: the category is `rule:<label>`, the rule is JSON text. */
export function exclusionRuleRow(input: RuleRowInput): PropertyBag {
  const { label, appliesTo = 'assets', field = 'name', operator = 'startsWith', value = 'TEST-' } = input;
  const definition = {
    rule: { label, appliesTo, field, operator, value },
    status: input.status ?? 'applied',
    ...(input.code === undefined ? {} : { code: input.code }),
    ...(input.reason === undefined ? {} : { reason: input.reason }),
    ...(input.kind === undefined ? {} : { kind: input.kind }),
    ...(input.source === undefined ? {} : { source: input.source }),
  };
  return {
    rowKind: 'exclusionRule',
    runId: input.runId ?? RUN_NEW,
    exclusionCategory: `rule:${label}`,
    ruleDefinition: JSON.stringify(definition),
  };
}

type LinkBreakdownInput = {
  view: string;
  property: string;
  by: string;
  label: string;
  /** The bucket's identity: `v:<value>`, `r:<index>` or `s:notset`. */
  id: string;
  /** The `top` a text bucket carries. */
  top?: number;
  eligible: number;
  passing: number;
  facilityId?: string;
};

export function linkBreakdownRow(input: LinkBreakdownInput): PropertyBag {
  return {
    rowKind: 'linkBreakdown',
    runId: RUN_NEW,
    runTimestamp: '2026-10-12T06:00:00.000Z',
    metricId: input.property,
    dimensionId: `cdf_cdm:CogniteCore:v1/${input.view}`,
    subKey: input.by,
    entityId: input.id,
    entityLabel: input.label,
    ...(input.top === undefined ? {} : { valueSum: input.top }),
    reportingUnitId: input.facilityId ?? 'north',
    facilityId: input.facilityId ?? 'north',
    eligibleCount: input.eligible,
    passingCount: input.passing,
    issueCount: input.eligible - input.passing,
  };
}
