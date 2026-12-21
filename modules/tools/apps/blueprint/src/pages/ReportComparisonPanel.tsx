import { buildReportComparisonOverview } from "@/Blueprint/reports/buildReportComparisonOverview";
import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import {
  reportMarkdownClassName,
  reportMessageComponents,
} from "@/Blueprint/reports/reportMarkdownClassName";
import { useReportMarkdown } from "@/Blueprint/reports/useSavedReports";
import { MessageResponse } from "@/components/markdown/MessageResponse";
import { formatSavedAt } from "@/utils/datetime";
import { cn } from "@/utils/ui";
import { useMemo } from "react";

function deltaCellClass(trend: "worse" | "better" | "neutral"): string {
  if (trend === "worse")
    return "bg-amber-100/80 font-medium text-amber-950 dark:bg-amber-950/40 dark:text-amber-100";
  if (trend === "better")
    return "bg-emerald-100/80 font-medium text-emerald-950 dark:bg-emerald-950/40 dark:text-emerald-100";
  return "text-muted-foreground";
}

type ReportComparisonPanelProps = {
  earlier: SavedBlueprintReport;
  later: SavedBlueprintReport;
};

/** Full markdown lives in Files API; list queries only return metadata (`markdown` is empty). */
export function ReportMarkdownColumn({ report }: { report: SavedBlueprintReport }) {
  const { data: markdown, isLoading, isError, error } = useReportMarkdown(report.id);

  return (
    <div className="flex flex-col rounded-md border border-border bg-card">
      <div className="flex-shrink-0 border-b border-border px-3 py-2">
        <div className="text-sm font-semibold text-foreground">{report.name}</div>
        <div className="text-xs text-muted-foreground">
          {report.blueprintName} · {formatSavedAt(report.savedAt)} · {report.savedByEmail}
        </div>
      </div>
      <div className="min-w-0 overflow-y-auto p-5">
        {isLoading ? (
          <p className="m-0 text-sm text-muted-foreground">Loading report…</p>
        ) : isError ? (
          <p className="m-0 text-sm text-destructive">
            {error instanceof Error ? error.message : "Could not load report content."}
          </p>
        ) : (
          <MessageResponse className={reportMarkdownClassName} components={reportMessageComponents}>
            {markdown ?? ""}
          </MessageResponse>
        )}
      </div>
    </div>
  );
}

export function ReportComparisonPanel({ earlier, later }: ReportComparisonPanelProps) {
  const overview = useMemo(() => buildReportComparisonOverview(earlier, later), [earlier, later]);

  const summaryMarkdown = useMemo(
    () => overview.summaryBullets.map((b) => `- ${b}`).join("\n"),
    [overview.summaryBullets]
  );

  return (
    <div className="flex w-full flex-col gap-4">
      <section
        className="rounded-lg border border-border bg-muted/30 p-4"
        aria-label="Comparison overview"
      >
        <h3 className="m-0 text-sm font-semibold text-foreground">Comparison overview</h3>
        <p className="mt-1 text-xs text-muted-foreground">
          Earlier: <span className="font-medium text-foreground">{overview.earlierReportName}</span>{" "}
          · Later: <span className="font-medium text-foreground">{overview.laterReportName}</span>
        </p>
        <div className="mt-3 text-sm">
          <MessageResponse className="prose-sm">{summaryMarkdown}</MessageResponse>
        </div>

        {overview.hasStructuredMetrics && overview.metricRows.length > 0 ? (
          <div className="mt-4 overflow-x-auto rounded-md border border-border bg-background">
            <table className="w-full min-w-[520px] border-collapse text-left text-xs">
              <thead>
                <tr className="border-b border-border bg-muted/50">
                  <th className="px-3 py-2 font-semibold">Metric</th>
                  <th className="px-3 py-2 font-semibold">Earlier</th>
                  <th className="px-3 py-2 font-semibold">Later</th>
                  <th className="px-3 py-2 font-semibold">Delta</th>
                </tr>
              </thead>
              <tbody>
                {overview.metricRows.map((row) => (
                  <tr key={row.id} className="border-b border-border last:border-0">
                    <td className="px-3 py-2 align-top text-muted-foreground">{row.label}</td>
                    <td className="px-3 py-2 align-top tabular-nums text-foreground">
                      {row.leftValue}
                    </td>
                    <td className="px-3 py-2 align-top tabular-nums text-foreground">
                      {row.rightValue}
                    </td>
                    <td
                      className={cn("px-3 py-2 align-top tabular-nums", deltaCellClass(row.trend))}
                    >
                      {row.deltaLabel}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
            <p className="border-t border-border px-3 py-2 text-[11px] text-muted-foreground">
              Rows above compare rules evaluated, critical exceedance duration, and percent outside
              critical versus the evaluation range. Delta shading:{" "}
              <span className="text-amber-900 dark:text-amber-200">amber</span> = worse for
              safety–economic signals;{" "}
              <span className="text-emerald-900 dark:text-emerald-200">green</span> = improvement.
            </p>
          </div>
        ) : null}

        {overview.equipmentInsights.length > 0 ? (
          <div className="mt-4">
            <h4 className="m-0 text-xs font-semibold uppercase tracking-wide text-muted-foreground">
              Key risk detail (Reason · envelope · equipment · condition · actions)
            </h4>
            <ul className="mt-2 grid list-none gap-2 p-0 sm:grid-cols-2">
              {overview.equipmentInsights.map((row, idx) => (
                <li
                  key={`${row.theme}-${row.side}-${idx}`}
                  className={cn(
                    "rounded-md border p-3 text-xs",
                    row.side === "earlier"
                      ? "border-amber-200/80 bg-amber-50/50 dark:border-amber-900/50 dark:bg-amber-950/20"
                      : "border-sky-200/80 bg-sky-50/50 dark:border-sky-900/50 dark:bg-sky-950/20"
                  )}
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-semibold text-foreground">{row.theme}</span>
                    <span
                      className={cn(
                        "rounded px-1.5 py-0.5 text-[10px] font-semibold uppercase",
                        row.side === "earlier"
                          ? "bg-amber-200/80 text-amber-950 dark:bg-amber-900 dark:text-amber-100"
                          : "bg-sky-200/80 text-sky-950 dark:bg-sky-900 dark:text-sky-100"
                      )}
                    >
                      {row.side === "earlier" ? "Earlier report" : "Later report"}
                    </span>
                  </div>
                  <dl className="mt-2 space-y-1.5 text-muted-foreground">
                    <div>
                      <dt className="font-medium text-foreground">Condition</dt>
                      <dd className="m-0">{row.condition}</dd>
                    </div>
                    <div>
                      <dt className="font-medium text-foreground">Reason</dt>
                      <dd className="m-0">{row.reason}</dd>
                    </div>
                    <div>
                      <dt className="font-medium text-foreground">Operating Envelope Guidance</dt>
                      <dd className="m-0">{row.operatingEnvelopeGuidance}</dd>
                    </div>
                    <div>
                      <dt className="font-medium text-foreground">
                        Component or Equipment Description
                      </dt>
                      <dd className="m-0">{row.componentOrEquipmentDescription}</dd>
                    </div>
                    <div>
                      <dt className="font-medium text-foreground">Engineering Basis</dt>
                      <dd className="m-0">{row.engineeringBasis}</dd>
                    </div>
                    <div>
                      <dt className="font-medium text-foreground">Reference</dt>
                      <dd className="m-0">{row.reference}</dd>
                    </div>
                    <div>
                      <dt className="font-medium text-foreground">Recommendation</dt>
                      <dd className="m-0">{row.recommendation}</dd>
                    </div>
                  </dl>
                </li>
              ))}
            </ul>
          </div>
        ) : null}
      </section>

      <p className="text-xs text-muted-foreground">
        Reports include an evaluation snapshot (rules, critical exceedance time, percent outside
        critical vs range) and per-risk Reason, Operating Envelope Guidance, and Component or
        Equipment Description. Scroll the compare dialog to see all sections, including the full
        report columns below.
      </p>

      <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
        {[earlier, later].map((rep) => (
          <ReportMarkdownColumn key={rep.id} report={rep} />
        ))}
      </div>
    </div>
  );
}
