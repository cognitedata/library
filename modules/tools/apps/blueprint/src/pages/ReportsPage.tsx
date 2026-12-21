import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import {
  useDeleteReport,
  useDownloadReport,
  useSavedReports,
} from "@/Blueprint/reports/useSavedReports";
import { ConfirmDeleteDialog } from "@/components/ConfirmDeleteDialog";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/aura/dropdown-menu";
import { ReportComparisonPanel } from "@/pages/ReportComparisonPanel";
import { ReportMarkdownColumn } from "@/pages/ReportComparisonPanel";
import { formatSavedAt } from "@/utils/datetime";
import { cn } from "@/utils/ui";
import { Button, Input, Modal, Tooltip } from "@cognite/cogs.js";
import { IconDots, IconFilter, IconInfoCircle, IconSearch, IconX } from "@tabler/icons-react";
import { useCallback, useMemo, useState } from "react";

export function rowMatchesFilters(
  row: SavedBlueprintReport,
  searchQuery: string,
  authorQ: string,
  blueprintQ: string,
  dateFrom: string,
  dateTo: string
): boolean {
  const q = searchQuery.trim().toLowerCase();
  if (q) {
    const haystack = `${row.name} ${row.blueprintName} ${row.savedByEmail}`.toLowerCase();
    if (!haystack.includes(q)) return false;
  }
  if (authorQ.trim() && !row.savedByEmail.toLowerCase().includes(authorQ.trim().toLowerCase())) {
    return false;
  }
  const bq = blueprintQ.trim().toLowerCase();
  if (bq && !row.blueprintName.toLowerCase().includes(bq)) {
    return false;
  }
  const t = new Date(row.savedAt).getTime();
  if (dateFrom.trim()) {
    const from = new Date(`${dateFrom.trim()}T00:00:00.000Z`).getTime();
    if (Number.isFinite(from) && t < from) return false;
  }
  if (dateTo.trim()) {
    const to = new Date(`${dateTo.trim()}T23:59:59.999Z`).getTime();
    if (Number.isFinite(to) && t > to) return false;
  }
  return true;
}

const REPORTS_PAGE_CLASS = "mx-auto w-full max-w-[1600px] px-6 py-8";

function countActiveAdvancedFilters(
  authorFilter: string,
  blueprintFilter: string,
  dateFrom: string,
  dateTo: string
): number {
  return [authorFilter, blueprintFilter, dateFrom, dateTo].filter((v) => v.trim().length > 0)
    .length;
}

export function ReportsPage() {
  const [searchQuery, setSearchQuery] = useState("");
  const [authorFilter, setAuthorFilter] = useState("");
  const [blueprintFilter, setBlueprintFilter] = useState("");
  const [dateFrom, setDateFrom] = useState("");
  const [dateTo, setDateTo] = useState("");
  const [filtersOpen, setFiltersOpen] = useState(false);
  const [selectedIds, setSelectedIds] = useState<string[]>([]);
  const [compareOpen, setCompareOpen] = useState(false);
  const [viewingReport, setViewingReport] = useState<SavedBlueprintReport | null>(null);
  const [pendingDeleteReportId, setPendingDeleteReportId] = useState<string | null>(null);

  const { data: allRows = [], isLoading, isError, isFetching, refetch } = useSavedReports();
  const deleteReportMutation = useDeleteReport();
  const downloadReportMutation = useDownloadReport();
  const toast = useOptionalToast();

  const activeAdvancedFilterCount = countActiveAdvancedFilters(
    authorFilter,
    blueprintFilter,
    dateFrom,
    dateTo
  );

  const filteredRows = useMemo(
    () =>
      allRows.filter((row) =>
        rowMatchesFilters(row, searchQuery, authorFilter, blueprintFilter, dateFrom, dateTo)
      ),
    [allRows, searchQuery, authorFilter, blueprintFilter, dateFrom, dateTo]
  );

  const clearAllFilters = useCallback(() => {
    setSearchQuery("");
    setAuthorFilter("");
    setBlueprintFilter("");
    setDateFrom("");
    setDateTo("");
    setSelectedIds([]);
  }, []);

  const clearAdvancedFilters = useCallback(() => {
    setAuthorFilter("");
    setBlueprintFilter("");
    setDateFrom("");
    setDateTo("");
  }, []);

  const toggleSelect = useCallback((id: string) => {
    setSelectedIds((prev) => {
      if (prev.includes(id)) return prev.filter((x) => x !== id);
      if (prev.length < 2) return [...prev, id];
      return prev;
    });
  }, []);

  /** Chronological order: metrics deltas and "earlier/later" copy assume left = older `savedAt`. */
  const comparePairSorted = useMemo(() => {
    if (selectedIds.length !== 2) return null;
    const a = allRows.find((r) => r.id === selectedIds[0]);
    const b = allRows.find((r) => r.id === selectedIds[1]);
    if (!a || !b) return null;
    const ta = new Date(a.savedAt).getTime();
    const tb = new Date(b.savedAt).getTime();
    return (Number.isFinite(ta) && Number.isFinite(tb) ? ta <= tb : a.savedAt <= b.savedAt)
      ? ([a, b] as const)
      : ([b, a] as const);
  }, [allRows, selectedIds]);

  const openCompare = useCallback(() => {
    if (selectedIds.length === 2) setCompareOpen(true);
  }, [selectedIds.length]);

  const closeCompare = useCallback(() => setCompareOpen(false), []);

  const handleDeleteReport = useCallback(
    (reportId: string) => {
      const name = allRows.find((r) => r.id === reportId)?.name;
      deleteReportMutation.mutate({ id: reportId, name });
    },
    [deleteReportMutation, allRows]
  );

  const handleConfirmDeleteReport = useCallback(() => {
    if (pendingDeleteReportId) {
      handleDeleteReport(pendingDeleteReportId);
    }
    setPendingDeleteReportId(null);
  }, [pendingDeleteReportId, handleDeleteReport]);

  const handleDownloadReport = useCallback(
    (reportId: string, reportName: string) => {
      downloadReportMutation.mutate(
        { reportId, reportName },
        {
          onError: (error) => {
            toast?.showToast({
              title: "Download failed",
              message: error instanceof Error ? error.message : "Could not download report as PDF.",
              variant: "error",
            });
          },
        }
      );
    },
    [downloadReportMutation, toast]
  );

  const compareTooltip =
    selectedIds.length === 2
      ? "Open side-by-side comparison"
      : selectedIds.length === 1
        ? "Select one more report to compare (max two)"
        : "Select two reports using the row checkboxes";

  if (isLoading) {
    return (
      <div className={REPORTS_PAGE_CLASS}>
        <h1 className="text-xl font-semibold text-foreground">Reports</h1>
        <div className="mt-8 text-center text-muted-foreground">Loading reports...</div>
      </div>
    );
  }

  return (
    <div className={REPORTS_PAGE_CLASS}>
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold text-foreground">Reports</h1>
          <p className="mt-1 text-sm text-muted-foreground">
            Saved snapshots from blueprint evaluations. Each save is kept until you delete it.
          </p>
          {/* A fixed-height status line, so nothing moves when a refresh starts or fails. */}
          <output
            className="m-0 flex h-6 items-center gap-2 text-xs text-muted-foreground"
            aria-live="polite"
          >
            {isError && allRows.length > 0 ? (
              <>
                <span>Couldn't refresh</span>
                <Button type="link" size="small" onClick={() => void refetch()}>
                  Retry
                </Button>
              </>
            ) : isFetching ? (
              <span>Refreshing…</span>
            ) : null}
          </output>
        </div>
        <Tooltip
          content="Click a row to view. Use checkboxes to compare two reports. Use ··· to download or delete."
          placement="bottom"
          maxWidth={280}
        >
          <button
            type="button"
            className="mt-1 inline-flex items-center gap-1.5 rounded-md px-2 py-1 text-xs text-muted-foreground transition-colors hover:bg-muted/60 hover:text-foreground"
            aria-label="How to use this page"
          >
            <IconInfoCircle className="size-3.5" aria-hidden />
            Tips
          </button>
        </Tooltip>
      </div>

      <div className="mt-6 overflow-hidden rounded-lg border border-border bg-card">
        <div className="flex flex-col gap-3 border-b border-border px-4 py-3 sm:flex-row sm:items-center">
          <div className="relative min-w-0 flex-1">
            <IconSearch
              className="pointer-events-none absolute left-3 top-1/2 size-4 -translate-y-1/2 text-muted-foreground"
              aria-hidden
            />
            <Input
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
              placeholder="Search by name, blueprint, or author…"
              className="pl-9"
              fullWidth
              aria-label="Search reports"
            />
            {searchQuery ? (
              <Tooltip content="Clear search">
                <button
                  type="button"
                  className="absolute right-2 top-1/2 -translate-y-1/2 rounded p-1 text-muted-foreground hover:bg-muted/60 hover:text-foreground"
                  onClick={() => setSearchQuery("")}
                  aria-label="Clear search"
                >
                  <IconX className="size-3.5" />
                </button>
              </Tooltip>
            ) : null}
          </div>

          <div className="flex shrink-0 items-center gap-2 self-stretch sm:self-auto">
            <DropdownMenu open={filtersOpen} onOpenChange={setFiltersOpen} modal={false}>
              <DropdownMenuTrigger asChild>
                <Button type="secondary" className="gap-1.5">
                  <IconFilter className="size-4" aria-hidden />
                  Filters
                  {activeAdvancedFilterCount > 0 ? (
                    <span className="rounded-full bg-primary px-1.5 py-0.5 text-[10px] font-semibold leading-none text-primary-foreground">
                      {activeAdvancedFilterCount}
                    </span>
                  ) : null}
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent
                align="end"
                className="w-80 p-0"
                onCloseAutoFocus={(e) => e.preventDefault()}
              >
                <div className="flex flex-col gap-3 p-4" onPointerDown={(e) => e.stopPropagation()}>
                  <div className="flex flex-col gap-1 text-sm">
                    <label htmlFor="reports-filter-author" className="font-medium text-foreground">
                      Saved by (email)
                    </label>
                    <Input
                      id="reports-filter-author"
                      value={authorFilter}
                      onChange={(e) => setAuthorFilter(e.target.value)}
                      placeholder="Filter by author"
                      fullWidth
                    />
                  </div>
                  <div className="flex flex-col gap-1 text-sm">
                    <label
                      htmlFor="reports-filter-blueprint"
                      className="font-medium text-foreground"
                    >
                      Blueprint
                    </label>
                    <Input
                      id="reports-filter-blueprint"
                      value={blueprintFilter}
                      onChange={(e) => setBlueprintFilter(e.target.value)}
                      placeholder="Blueprint name"
                      fullWidth
                    />
                  </div>
                  <div className="flex flex-col gap-1 text-sm">
                    <span className="font-medium text-foreground">Date range</span>
                    <div className="grid grid-cols-[1fr_auto_1fr] items-center gap-2">
                      <Input
                        type="date"
                        value={dateFrom}
                        onChange={(e) => setDateFrom(e.target.value)}
                        aria-label="From date"
                        fullWidth
                      />
                      <span className="text-xs text-muted-foreground">–</span>
                      <Input
                        type="date"
                        value={dateTo}
                        onChange={(e) => setDateTo(e.target.value)}
                        aria-label="To date"
                        fullWidth
                      />
                    </div>
                  </div>
                  <div className="flex justify-end gap-2 border-t border-border pt-3">
                    <Button
                      type="ghost"
                      size="small"
                      onClick={clearAdvancedFilters}
                      disabled={activeAdvancedFilterCount === 0}
                    >
                      Clear filters
                    </Button>
                    <Button type="primary" size="small" onClick={() => setFiltersOpen(false)}>
                      Done
                    </Button>
                  </div>
                </div>
              </DropdownMenuContent>
            </DropdownMenu>

            <Tooltip content={compareTooltip} placement="bottom">
              <span className="inline-flex">
                <Button type="primary" onClick={openCompare} disabled={selectedIds.length !== 2}>
                  Compare
                  {selectedIds.length > 0 ? ` (${selectedIds.length})` : ""}
                </Button>
              </span>
            </Tooltip>
          </div>
        </div>

        {selectedIds.length === 1 ? (
          <div className="border-b border-border bg-muted/30 px-4 py-2 text-xs text-muted-foreground">
            <span className="font-medium text-foreground">1 selected</span> — pick one more report
            to compare.
          </div>
        ) : null}

        <div className="overflow-x-auto">
          <table className="w-full min-w-[880px] border-collapse text-left text-sm">
            <thead>
              <tr className="border-b border-border bg-muted/40">
                <th className="w-10 px-3 py-2" aria-label="Select" />
                <th className="px-3 py-2 font-semibold">Name</th>
                <th className="px-3 py-2 font-semibold">Blueprint</th>
                <th className="px-3 py-2 font-semibold">Saved by</th>
                <th className="whitespace-nowrap px-3 py-2 font-semibold">Saved at</th>
                <th className="w-20 whitespace-nowrap px-3 py-2 text-right font-semibold">
                  Actions
                </th>
              </tr>
            </thead>
            <tbody>
              {filteredRows.length === 0 ? (
                <tr>
                  <td colSpan={6} className="px-3 py-10 text-center text-muted-foreground">
                    {isError && allRows.length === 0 ? (
                      <span className="inline-flex items-center gap-2">
                        <span className="text-red-700">Couldn't load reports</span>
                        <Button type="secondary" size="small" onClick={() => void refetch()}>
                          Retry
                        </Button>
                      </span>
                    ) : allRows.length === 0 ? (
                      "No saved reports yet."
                    ) : (
                      "No reports match the current filters."
                    )}
                  </td>
                </tr>
              ) : (
                filteredRows.map((row) => (
                  <tr
                    key={row.id}
                    className={cn(
                      "border-b border-border last:border-0 cursor-pointer hover:bg-muted/30",
                      selectedIds.includes(row.id) && "bg-muted/20"
                    )}
                    tabIndex={0}
                    onClick={() => setViewingReport(row)}
                    onKeyDown={(e) => {
                      if (e.key === "Enter" || e.key === " ") {
                        e.preventDefault();
                        setViewingReport(row);
                      }
                    }}
                  >
                    <td
                      className="px-3 py-2 align-middle"
                      onClick={(e) => e.stopPropagation()}
                      onKeyDown={(e) => e.stopPropagation()}
                    >
                      <input
                        type="checkbox"
                        className="h-4 w-4 rounded border-border"
                        checked={selectedIds.includes(row.id)}
                        onChange={() => toggleSelect(row.id)}
                        disabled={!selectedIds.includes(row.id) && selectedIds.length >= 2}
                        aria-label={`Select ${row.name}`}
                      />
                    </td>
                    <td className="truncate px-3 py-2 align-middle font-medium text-foreground">
                      {row.name}
                    </td>
                    <td className="truncate px-3 py-2 align-middle text-muted-foreground">
                      {row.blueprintName}
                    </td>
                    <td className="truncate px-3 py-2 align-middle text-muted-foreground">
                      {row.savedByEmail}
                    </td>
                    <td className="whitespace-nowrap px-3 py-2 align-middle text-muted-foreground">
                      {formatSavedAt(row.savedAt)}
                    </td>
                    <td
                      className="w-20 px-3 py-2 text-right align-middle"
                      onClick={(e) => e.stopPropagation()}
                      onKeyDown={(e) => e.stopPropagation()}
                    >
                      <DropdownMenu modal={false}>
                        <DropdownMenuTrigger asChild>
                          <Button type="ghost" size="small" aria-label="Report actions">
                            <IconDots className="size-4" />
                          </Button>
                        </DropdownMenuTrigger>
                        <DropdownMenuContent align="end">
                          <DropdownMenuItem onClick={() => setViewingReport(row)}>
                            Open
                          </DropdownMenuItem>
                          <DropdownMenuItem onClick={() => handleDownloadReport(row.id, row.name)}>
                            Download as PDF
                          </DropdownMenuItem>
                          <DropdownMenuSeparator />
                          <DropdownMenuItem
                            className="!text-red-600 focus:!text-red-600 data-[highlighted]:!text-red-600"
                            onClick={() => setPendingDeleteReportId(row.id)}
                          >
                            Delete
                          </DropdownMenuItem>
                        </DropdownMenuContent>
                      </DropdownMenu>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>

        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-border px-4 py-2 text-xs text-muted-foreground">
          <span>
            {filteredRows.length} report{filteredRows.length !== 1 ? "s" : ""}
            {filteredRows.length < allRows.length ? ` of ${allRows.length}` : ""}
          </span>
          {searchQuery || activeAdvancedFilterCount > 0 ? (
            <button
              type="button"
              className="text-foreground underline-offset-2 hover:underline"
              onClick={clearAllFilters}
            >
              Clear all filters
            </button>
          ) : null}
        </div>
      </div>

      {comparePairSorted ? (
        <Modal
          visible={compareOpen}
          onCancel={closeCompare}
          title="Compare reports"
          width={1180}
          footer={[
            <Button key="close" type="primary" onClick={closeCompare}>
              Close
            </Button>,
          ]}
        >
          <div className="max-h-[calc(100vh-10rem)] min-h-0 overflow-y-auto overflow-x-hidden pr-1 [scrollbar-gutter:stable]">
            <ReportComparisonPanel earlier={comparePairSorted[0]} later={comparePairSorted[1]} />
          </div>
        </Modal>
      ) : null}

      {viewingReport ? (
        <Modal
          visible={!!viewingReport}
          onCancel={() => setViewingReport(null)}
          title={viewingReport.name}
          width={900}
          footer={[
            <Button key="close" type="primary" onClick={() => setViewingReport(null)}>
              Close
            </Button>,
          ]}
        >
          <div className="max-h-[calc(100vh-10rem)] min-h-0 overflow-y-auto overflow-x-hidden pr-1 [scrollbar-gutter:stable]">
            <ReportMarkdownColumn report={viewingReport} />
          </div>
        </Modal>
      ) : null}

      <ConfirmDeleteDialog
        open={pendingDeleteReportId !== null}
        title="Delete report?"
        description="This cannot be undone. The report PDF will be permanently removed from CDF Files."
        onConfirm={handleConfirmDeleteReport}
        onCancel={() => setPendingDeleteReportId(null)}
        loading={deleteReportMutation.isPending}
      />
    </div>
  );
}
