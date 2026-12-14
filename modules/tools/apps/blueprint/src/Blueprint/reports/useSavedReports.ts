/**
 * React Query hooks for saved blueprint reports
 *
 * Provides query and mutation hooks for loading, saving, and deleting reports
 */

import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import {
  deleteReport,
  downloadReportAsPdf,
  getReportMarkdown,
  listReports,
  saveReport,
} from "@/Blueprint/service/blueprint-report.service";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import { useCogniteSdk } from "@cognite/app-sdk/react";
import { toast } from "@cognite/cogs.js";
import { type QueryClient, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";

/**
 * Query key factory for blueprint reports
 */
export const reportQueryKeys = {
  all: ["blueprint-reports"] as const,
  list: (blueprintExternalId?: string) =>
    blueprintExternalId ? ["blueprint-reports", blueprintExternalId] : ["blueprint-reports", "all"],
  markdown: (reportId?: string) => ["blueprint-report-markdown", reportId] as const,
};

/** How long a just-saved report stays in lists that come back without it (a lagging refetch). */
export const RECENT_REPORT_KEEP_MS = 60_000;

/** Reports saved in this session in the last `RECENT_REPORT_KEEP_MS`, by id. */
const recentlySaved = new Map<string, { report: SavedBlueprintReport; at: number }>();

/** Test hook: forget the just-saved reports. */
export function clearRecentlySavedReports(): void {
  recentlySaved.clear();
}

/** A report as a list row: lists never hold the markdown (it loads on demand). */
const asListRow = (report: SavedBlueprintReport): SavedBlueprintReport => ({
  ...report,
  markdown: "",
});

/** Whether a list key (`reportQueryKeys.list`) should hold a report of this blueprint. */
const listKeyHolds = (key: readonly unknown[], blueprintExternalId: string) =>
  key[1] === "all" || key[1] === blueprintExternalId;

/** Newest first, the id breaking ties, like the server's list. */
const newestFirst = (a: SavedBlueprintReport, b: SavedBlueprintReport) =>
  b.savedAt.localeCompare(a.savedAt) || a.id.localeCompare(b.id);

/**
 * Puts a report at its place in a list (newest first), replacing a row with the same id. Rows
 * already listed keep their order.
 */
export function withReport(
  list: readonly SavedBlueprintReport[] | undefined,
  report: SavedBlueprintReport
): SavedBlueprintReport[] {
  const rest = (list ?? []).filter((row) => row.id !== report.id);
  const at = rest.findIndex((row) => newestFirst(asListRow(report), row) < 0);
  const row = asListRow(report);
  return at === -1 ? [...rest, row] : [...rest.slice(0, at), row, ...rest.slice(at)];
}

/**
 * Adds the reports saved here in the last minute that a fetched list doesn't have yet (DMS lists
 * can lag a write), so a report never vanishes from the list right after its save.
 */
export function withRecentlySavedReports(
  list: readonly SavedBlueprintReport[],
  blueprintExternalId: string | undefined,
  now = Date.now()
): SavedBlueprintReport[] {
  let merged = [...list];
  for (const [id, { report, at }] of recentlySaved) {
    if (now - at > RECENT_REPORT_KEEP_MS) {
      recentlySaved.delete(id);
      continue;
    }
    if (blueprintExternalId && report.blueprintExternalId !== blueprintExternalId) continue;
    if (!merged.some((row) => row.id === id)) merged = withReport(merged, report);
  }
  return merged;
}

/**
 * Fetch saved reports for a blueprint (or all reports if no blueprint specified)
 */
export function useSavedReports(blueprintExternalId?: string) {
  const sdk = useCogniteSdk();

  return useQuery({
    queryKey: reportQueryKeys.list(blueprintExternalId),
    queryFn: async () => {
      if (!sdk) return [];
      return withRecentlySavedReports(
        await listReports(sdk, blueprintExternalId),
        blueprintExternalId
      );
    },
    enabled: !!sdk,
    staleTime: 5 * 60 * 1000, // 5 minutes
  });
}

/**
 * Fetch the markdown content of a report
 */
export function useReportMarkdown(reportId?: string) {
  const sdk = useCogniteSdk();

  return useQuery({
    queryKey: reportQueryKeys.markdown(reportId),
    queryFn: async () => {
      if (!sdk || !reportId) return "";
      return getReportMarkdown(sdk, reportId);
    },
    enabled: !!sdk && !!reportId,
    staleTime: Number.POSITIVE_INFINITY, // Markdown content doesn't change
  });
}

/**
 * Mutation to save a new report
 */
export function useSaveReport() {
  const sdk = useCogniteSdk();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async (payload: {
      report: SavedBlueprintReport;
      userEmail: string;
    }) => {
      if (!sdk) {
        throw new Error("Dune SDK not available");
      }
      return saveReport(sdk, payload.report, payload.userEmail);
    },
    onSuccess: (savedReport) => {
      showSavedReport(queryClient, savedReport);
    },
  });
}

/**
 * Mutation to delete a report
 */
export function useDeleteReport() {
  const sdk = useCogniteSdk();
  const queryClient = useQueryClient();
  const toastContext = useOptionalToast();

  return useMutation({
    mutationFn: async ({ id }: { id: string; name?: string }) => {
      if (!sdk) {
        throw new Error("Dune SDK not available");
      }
      await deleteReport(sdk, id);
    },
    onSuccess: (_data, { id, name }) => {
      forgetReport(queryClient, id);
      toastContext?.showToast({
        title: name ? `Deleted report "${name}"` : "Report deleted",
        variant: "delete",
      });
    },
    onError: () => {
      toast.error("Failed to delete report. Please try again.");
    },
  });
}

/**
 * Mutation to download a report as PDF
 */
export function useDownloadReport() {
  const sdk = useCogniteSdk();

  return useMutation({
    mutationFn: async (payload: { reportId: string; reportName: string }) => {
      if (!sdk) {
        throw new Error("Dune SDK not available");
      }
      await downloadReportAsPdf(sdk, payload.reportId, payload.reportName);
    },
  });
}

/**
 * A saved report shows at once: it goes into the lists already loaded that should hold it (all
 * reports, and its own blueprint's; never another blueprint's), its content is cached from what was
 * just written (it opens without a download), and lists refetched in the next minute keep it even
 * when they come back without it. Then the lists refetch.
 */
export function showSavedReport(queryClient: QueryClient, report: SavedBlueprintReport): void {
  recentlySaved.set(report.id, { report, at: Date.now() });
  queryClient.setQueryData(reportQueryKeys.markdown(report.id), report.markdown);
  for (const [key, list] of queryClient.getQueriesData<SavedBlueprintReport[]>({
    queryKey: reportQueryKeys.all,
  })) {
    if (list && listKeyHolds(key, report.blueprintExternalId)) {
      queryClient.setQueryData(key, withReport(list, report));
    }
  }
  void queryClient.invalidateQueries({ queryKey: reportQueryKeys.all });
}

/** A deleted report leaves every list at once and can't come back through the just-saved set. */
export function forgetReport(queryClient: QueryClient, reportId: string): void {
  recentlySaved.delete(reportId);
  queryClient.setQueriesData<SavedBlueprintReport[]>({ queryKey: reportQueryKeys.all }, (list) =>
    list?.filter((row) => row.id !== reportId)
  );
  queryClient.removeQueries({ queryKey: reportQueryKeys.markdown(reportId) });
  void queryClient.invalidateQueries({ queryKey: reportQueryKeys.all });
}
