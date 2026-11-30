import type { DimensionId, MetricId } from './ids';
import type { Tier } from './tier';

export type QualityMetric = {
  id: MetricId;
  dimensionId: DimensionId;
  labelKey: string;
  direction: 'critical' | 'informational';
  /** Percentage 0–100 when applicable; null for count-only metrics. */
  valuePercent: number | null;
  count: number | null;
  tier: Tier | 'all';
};

export type QualityIssueKind =
  | 'orphan-asset'
  | 'depth-outlier'
  | 'type-gap'
  | 'unmatched-equipment'
  | 'manufacturer-gap'
  | 'orphan-timeseries'
  | 'stale-timeseries'
  | 'tier1-ts-gap'
  | 'inferred-tag-gap'
  | 'unlinked-maintenance'
  | 'wo-without-notification'
  | 'tier1-maintenance-gap'
  | 'low-confidence-annotation'
  | 'unprocessed-file'
  | 'pending-review'
  | 'pattern-annotation-gap'
  | 'unlinked-3d'
  | 'bbox-gap'
  | 'unlinked-file'
  | 'missing-metadata'
  | 'upload-gap'
  | 'stale-annotation-link'
  | 'uncontextualized-revision'
  | 'active-child-retired-parent'
  | 'broken-cross-view-link';

export type QualityIssue = {
  id: string;
  kind: QualityIssueKind;
  dimensionId: DimensionId;
  metricId: MetricId;
  entityId: string;
  entityLabel: string;
  tier: Tier;
  facilityId: string;
  divisionId: string;
  disciplineId: string;
  ownerId: string;
  detail: string;
};

export type SuggestedActionKind =
  | 'export-list'
  | 'notify-owner'
  | 'rerun-metric'
  | 'review-queue'
  | 'escalate-steward';

export type SuggestedAction = {
  id: string;
  issueId: string;
  kind: SuggestedActionKind;
  actionKey: string;
  ownerId: string | null;
};

export type AlertSeverity = 'critical' | 'warning' | 'info';

export type AlertType =
  | 'tier-threshold'
  | 'pending-review'
  | 'recurrence'
  | 'workflow-failure';

export type Alert = {
  id: string;
  type: AlertType;
  severity: AlertSeverity;
  titleKey: string;
  bodyKey: string;
  dimensionId: DimensionId;
  metricId: MetricId | null;
  facilityId: string | null;
  ownerId: string | null;
  status: 'open' | 'acknowledged';
  createdAt: string;
};

export type TrendSnapshot = {
  metricId: MetricId;
  capturedAt: string;
  valuePercent: number;
  windowLabel: string;
  tier?: Tier;
};

export type InsightSource = 'rule' | 'ai';

export type Insight = {
  id: string;
  dimensionId: DimensionId;
  source: InsightSource;
  messageKey: string;
  mentionsTier: Tier | 'all';
  facilityId: string | null;
};

export type ExclusionBucketKind =
  | 'missing-upstream-target'
  | 'invalid-ocr'
  | 'synthetic-timeseries'
  | 'historical-retired'
  | 'location-centric-files'
  | 'user-file-extension'
  | 'user-tag-pattern'
  | 'user-rule'
  | 'user-decommissioned-equipment';

export type ExclusionRuleKind = 'file-extension' | 'tag-pattern' | 'lifecycle-status' | 'id-prefix';

export type ExclusionRule = {
  id: string;
  kind: ExclusionRuleKind;
  label: string;
  pattern: string;
  enabled: boolean;
  source: 'system' | 'user';
  excludedCount: number;
};

/** The operators of an exclusion rule. The function decides which of them a field's type allows. */
export const EXCLUSION_RULE_OPERATORS = [
  'equals',
  'notEquals',
  'startsWith',
  'endsWith',
  'contains',
  'includes',
  'in',
  'greaterThan',
  'lessThan',
  'before',
  'after',
  'isEmpty',
  'isNotEmpty',
] as const;

export type RunExclusionOperator = (typeof EXCLUSION_RULE_OPERATORS)[number];

/** A rule the config file gives a run (spec 001): it removes entities from the measurement. */
export type RunExclusionRule = {
  label: string;
  /** A kind of entity (`assets`, `timeSeries`, ...) or a view of the config file's models. */
  appliesTo: string;
  field: string;
  operator: RunExclusionOperator;
  /** Left out for `isEmpty` and `isNotEmpty`; a list for `in`. */
  value?: string | number | boolean | readonly (string | number)[];
};

export type ExclusionBucket = {
  kind: ExclusionBucketKind;
  labelKey: string;
  /** The text to show when it is not a translation: the label of a rule, as the person wrote it. */
  label?: string;
  count: number;
  source: 'system' | 'user';
};
