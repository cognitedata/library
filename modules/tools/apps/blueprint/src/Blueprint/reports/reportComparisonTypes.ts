/**
 * Types for saved blueprint report comparison and list/detail UI.
 * Metrics drive the compare modal: rules evaluated, critical exceedance duration, % outside critical vs window,
 * plus per-risk narrative fields (Condition / Reason / envelope / equipment / basis / reference / action).
 */

export type ReportThemeContext = {
  /** Key risk title as in "Key Risks & Recommendations" */
  theme: string;
  /** Rule / evaluation line, e.g. expression or threshold text */
  condition: string;
  /** Why the exceedance matters (operational / safety–economic context). */
  reason: string;
  /** Licensor or site limits that bound acceptable operation. */
  operatingEnvelopeGuidance: string;
  /** Equipment, tags, or train in scope for the risk. */
  componentOrEquipmentDescription: string;
  engineeringBasis: string;
  reference: string;
  recommendation: string;
};

export type ReportComparisonMetrics = {
  evaluationWindowHours: number;
  timeSeriesRulesEvaluated: number;
  criticalRuleExceedanceMinutes: number;
  /** Percentage of evaluated samples outside the critical rule band (0–100). */
  percentTimeOutsideCritical: number;
  uniqueAssetCount: number;
  uniqueTimeSeriesCount: number;
  actionItemCount: number;
  primaryThemes: ReportThemeContext[];
};

/** A persisted blueprint analysis report (DMS + Files API); see blueprint-report.service.ts */
export type SavedBlueprintReport = {
  id: string;
  name: string;
  markdown: string;
  blueprintExternalId: string;
  blueprintName: string;
  savedAt: string;
  savedByEmail: string;
  /** When present, drives the compare modal metrics table. */
  comparisonMetrics?: ReportComparisonMetrics;
};
