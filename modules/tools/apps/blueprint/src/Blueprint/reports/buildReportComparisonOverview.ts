import type {
  ReportThemeContext,
  SavedBlueprintReport,
} from "@/Blueprint/reports/reportComparisonTypes";

export type MetricDeltaRow = {
  id: string;
  label: string;
  leftValue: string;
  rightValue: string;
  /** Plain-language delta, e.g. "+18 min" or "−2.9 pts" */
  deltaLabel: string;
  trend: "worse" | "better" | "neutral";
};

export type EquipmentInsightRow = {
  theme: string;
  side: "earlier" | "later";
  condition: string;
  reason: string;
  operatingEnvelopeGuidance: string;
  componentOrEquipmentDescription: string;
  engineeringBasis: string;
  reference: string;
  recommendation: string;
};

export type ReportComparisonOverview = {
  earlierReportName: string;
  laterReportName: string;
  summaryBullets: string[];
  metricRows: MetricDeltaRow[];
  equipmentInsights: EquipmentInsightRow[];
  /** True when both reports supplied structured metrics */
  hasStructuredMetrics: boolean;
};

function formatMinutes(total: number): string {
  const h = Math.floor(total / 60);
  const m = total % 60;
  if (h <= 0) return `${m} min`;
  if (m === 0) return `${h} h`;
  return `${h} h ${m} min`;
}

function formatPercent(n: number): string {
  return `${n.toFixed(1)}%`;
}

function collectThemeInsights(
  themes: ReportThemeContext[],
  side: "earlier" | "later"
): EquipmentInsightRow[] {
  return themes.map((t) => ({
    theme: t.theme,
    side,
    condition: t.condition,
    reason: t.reason,
    operatingEnvelopeGuidance: t.operatingEnvelopeGuidance,
    componentOrEquipmentDescription: t.componentOrEquipmentDescription,
    engineeringBasis: t.engineeringBasis,
    reference: t.reference,
    recommendation: t.recommendation,
  }));
}

function deltaTrendForExceedance(deltaMinutes: number): "worse" | "better" | "neutral" {
  if (deltaMinutes > 0) return "worse";
  if (deltaMinutes < 0) return "better";
  return "neutral";
}

function deltaTrendForPercentOutside(delta: number): "worse" | "better" | "neutral" {
  if (delta > 0) return "worse";
  if (delta < 0) return "better";
  return "neutral";
}

function deltaTrendForRules(delta: number): "worse" | "better" | "neutral" {
  if (delta > 0) return "neutral";
  if (delta < 0) return "neutral";
  return "neutral";
}

/**
 * Builds a high-level comparison when two reports are shown side by side.
 * Uses optional `comparisonMetrics` on each row; otherwise returns a short structural-only summary.
 */
export function buildReportComparisonOverview(
  earlier: SavedBlueprintReport,
  later: SavedBlueprintReport
): ReportComparisonOverview {
  const L = earlier.comparisonMetrics;
  const R = later.comparisonMetrics;

  if (!L || !R) {
    return {
      earlierReportName: earlier.name,
      laterReportName: later.name,
      hasStructuredMetrics: false,
      summaryBullets: [
        "Structured comparison metrics are shown when both reports include evaluation snapshots (for example, seeded library reports).",
        "Use the full narratives below to compare wording, risk themes, and action items section by section.",
      ],
      metricRows: [],
      equipmentInsights: [],
    };
  }

  const dRules = R.timeSeriesRulesEvaluated - L.timeSeriesRulesEvaluated;
  const dCritMin = R.criticalRuleExceedanceMinutes - L.criticalRuleExceedanceMinutes;
  const dPct = R.percentTimeOutsideCritical - L.percentTimeOutsideCritical;
  const dTs = R.uniqueTimeSeriesCount - L.uniqueTimeSeriesCount;
  const dAssets = R.uniqueAssetCount - L.uniqueAssetCount;
  const dActions = R.actionItemCount - L.actionItemCount;

  const metricRows: MetricDeltaRow[] = [
    {
      id: "rules",
      label: "Time series rules — compare & calculate",
      leftValue: String(L.timeSeriesRulesEvaluated),
      rightValue: String(R.timeSeriesRulesEvaluated),
      deltaLabel: dRules === 0 ? "—" : `${dRules > 0 ? "+" : ""}${dRules}`,
      trend: deltaTrendForRules(dRules),
    },
    {
      id: "exceed",
      label: "Total duration in critical rule exceedance",
      leftValue: formatMinutes(L.criticalRuleExceedanceMinutes),
      rightValue: formatMinutes(R.criticalRuleExceedanceMinutes),
      deltaLabel:
        dCritMin === 0 ? "—" : `${dCritMin > 0 ? "+" : ""}${formatMinutes(Math.abs(dCritMin))}`,
      trend: deltaTrendForExceedance(dCritMin),
    },
    {
      id: "pct",
      label: "% outside critical rule vs time in evaluation range",
      leftValue: formatPercent(L.percentTimeOutsideCritical),
      rightValue: formatPercent(R.percentTimeOutsideCritical),
      deltaLabel: dPct === 0 ? "—" : `${dPct > 0 ? "+" : ""}${Math.abs(dPct).toFixed(1)} pts`,
      trend: deltaTrendForPercentOutside(dPct),
    },
    {
      id: "ts",
      label: "Unique time series (Overview)",
      leftValue: String(L.uniqueTimeSeriesCount),
      rightValue: String(R.uniqueTimeSeriesCount),
      deltaLabel: dTs === 0 ? "—" : `${dTs > 0 ? "+" : ""}${dTs}`,
      trend: dTs > 0 ? "neutral" : dTs < 0 ? "neutral" : "neutral",
    },
    {
      id: "assets",
      label: "Unique assets (Overview)",
      leftValue: String(L.uniqueAssetCount),
      rightValue: String(R.uniqueAssetCount),
      deltaLabel: dAssets === 0 ? "—" : `${dAssets > 0 ? "+" : ""}${dAssets}`,
      trend: "neutral",
    },
    {
      id: "window",
      label: "Evaluation window",
      leftValue: `${L.evaluationWindowHours} h`,
      rightValue: `${R.evaluationWindowHours} h`,
      deltaLabel:
        R.evaluationWindowHours === L.evaluationWindowHours
          ? "—"
          : `${R.evaluationWindowHours - L.evaluationWindowHours > 0 ? "+" : ""}${R.evaluationWindowHours - L.evaluationWindowHours} h`,
      trend: "neutral",
    },
    {
      id: "actions",
      label: "Action items (count)",
      leftValue: String(L.actionItemCount),
      rightValue: String(R.actionItemCount),
      deltaLabel: dActions === 0 ? "—" : `${dActions > 0 ? "+" : ""}${dActions}`,
      trend: "neutral",
    },
  ];

  const summaryBullets: string[] = [
    "Compared on **time series rules evaluated**, **total duration of critical rule exceedances**, and **percentage outside the critical rule versus time in range**. Key-risk cards pull **Reason** (why it matters), **Operating Envelope Guidance**, and **Component or Equipment Description** (what is affected).",
  ];
  if (dCritMin !== 0) {
    summaryBullets.push(
      dCritMin > 0
        ? `Critical-rule exceedance duration **increased** by ${formatMinutes(dCritMin)} in the later report — worth prioritizing in handover.`
        : `Critical-rule exceedance duration **decreased** by ${formatMinutes(-dCritMin)} in the later report.`
    );
  }
  if (dPct !== 0) {
    summaryBullets.push(
      dPct > 0
        ? `Time spent **outside** the critical band rose by **${Math.abs(dPct).toFixed(1)} percentage points** — alignment with economic / safety rules may have shifted.`
        : `Time outside the critical band **improved** by **${Math.abs(dPct).toFixed(1)} percentage points**.`
    );
  }
  if (dRules !== 0) {
    summaryBullets.push(
      `Rule evaluation footprint changed (**${dRules > 0 ? "+" : ""}${dRules}** rules) — check whether new time series links or bundle toggles explain the delta.`
    );
  }
  if (dTs !== 0) {
    summaryBullets.push(
      `Unique time series count differs (**${dTs > 0 ? "+" : ""}${dTs}**) between snapshots; compare **1) Blueprint Overview** in each report for blueprint scope.`
    );
  }
  if (summaryBullets.length === 1) {
    summaryBullets.push(
      "Key quantitative metrics match between these two snapshots; differences are likely in narrative emphasis or action-item wording — scan **2) Risks & Recommendations** and **3) Action Items** below."
    );
  }

  const equipmentInsights: EquipmentInsightRow[] = [
    ...collectThemeInsights(L.primaryThemes, "earlier"),
    ...collectThemeInsights(R.primaryThemes, "later"),
  ];

  return {
    earlierReportName: earlier.name,
    laterReportName: later.name,
    hasStructuredMetrics: true,
    summaryBullets,
    metricRows,
    equipmentInsights,
  };
}
