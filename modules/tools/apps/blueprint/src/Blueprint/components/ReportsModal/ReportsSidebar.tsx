import { filterReportsBySearchQuery } from "@/Blueprint/components/ReportsModal/filterReportsBySearchQuery";
import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import { ConfirmDeleteDialog } from "@/components/ConfirmDeleteDialog";
import { formatSavedAt } from "@/utils/datetime";
import { Button, Dropdown, Input, Menu } from "@cognite/cogs.js";
import { IconDots, IconPlus, IconSearch } from "@tabler/icons-react";
import { useDeferredValue, useMemo, useState } from "react";

export type ReportsSidebarProps = {
  reports: SavedBlueprintReport[];
  isLoading: boolean;
  /** The last list fetch failed: an empty list says so (never "No saved reports yet"). */
  loadFailed?: boolean;
  /** A refetch is running while reports are listed. */
  isRefreshing?: boolean;
  /** Fetch the list again (after a failure). */
  onRetry?: () => void;
  selectedId: string | null;
  draftActive: boolean;
  searchQuery: string;
  onSearchChange: (q: string) => void;
  onSelectReport: (id: string) => void;
  onCreateNew: () => void;
  createDisabled: boolean;
  onDownloadReport?: (id: string, name: string) => void;
  onDeleteReport?: (id: string) => void;
};

export function ReportsSidebar({
  reports,
  isLoading,
  loadFailed = false,
  isRefreshing = false,
  onRetry,
  selectedId,
  draftActive,
  searchQuery,
  onSearchChange,
  onSelectReport,
  onCreateNew,
  createDisabled,
  onDownloadReport,
  onDeleteReport,
}: ReportsSidebarProps) {
  const [pendingDeleteReportId, setPendingDeleteReportId] = useState<string | null>(null);
  const deferred = useDeferredValue(searchQuery.trim());
  const filtered = useMemo(
    () => filterReportsBySearchQuery(reports, deferred),
    [reports, deferred]
  );

  return (
    <div className="flex h-full min-h-0 w-[350px] flex-shrink-0 flex-col border-r border-border bg-muted/30">
      <div className="flex flex-shrink-0 items-center gap-2 border-b border-border p-3">
        <div className="flex min-w-0 flex-1 items-center gap-2">
          <IconSearch className="size-4 shrink-0 text-muted-foreground" aria-hidden />
          <Input
            className="min-w-0 flex-1"
            value={searchQuery}
            onChange={(e) => onSearchChange(e.target.value)}
            placeholder="Search reports…"
            aria-label="Search reports by title or author"
          />
        </div>
        <Button
          type="primary"
          size="small"
          aria-label="Generate new report"
          title="Generate new report"
          disabled={createDisabled}
          onClick={onCreateNew}
        >
          <IconPlus className="size-4" aria-hidden />
        </Button>
      </div>

      {/* One fixed-height status line, so the list never moves when a refresh starts or fails. */}
      <output
        className="flex h-7 flex-shrink-0 items-center justify-end gap-2 border-b border-border px-3 text-xs text-muted-foreground"
        aria-live="polite"
      >
        {loadFailed && reports.length > 0 ? (
          <>
            <span>Couldn't refresh</span>
            {onRetry ? (
              <Button type="link" size="small" onClick={onRetry}>
                Retry
              </Button>
            ) : null}
          </>
        ) : isRefreshing ? (
          <span>Refreshing…</span>
        ) : null}
      </output>

      <div className="min-h-0 flex-1 overflow-y-auto [scrollbar-gutter:stable]">
        {isLoading ? (
          <p className="px-3 py-4 text-sm text-muted-foreground">Loading reports…</p>
        ) : loadFailed && reports.length === 0 ? (
          <div className="flex items-center justify-between gap-2 px-3 py-4 text-sm">
            <span className="text-red-700">Couldn't load reports</span>
            {onRetry ? (
              <Button type="secondary" size="small" onClick={onRetry}>
                Retry
              </Button>
            ) : null}
          </div>
        ) : reports.length === 0 ? (
          <p className="px-3 py-4 text-sm text-muted-foreground">
            No saved reports yet for this blueprint.
          </p>
        ) : filtered.length === 0 ? (
          <p className="px-3 py-4 text-sm text-muted-foreground">No reports match your search.</p>
        ) : (
          <ul className="m-0 list-none p-0">
            {filtered.map((row) => {
              const isSelected = !draftActive && selectedId === row.id;
              return (
                <li key={row.id} className="border-b border-border last:border-0">
                  <div className="flex items-stretch">
                    <button
                      type="button"
                      className={`flex flex-1 flex-col items-stretch gap-1 px-3 py-3 text-left transition-colors hover:bg-muted/50 ${
                        isSelected
                          ? "border-l-4 border-l-primary bg-accent"
                          : "border-l-4 border-l-transparent"
                      }`}
                      onClick={() => onSelectReport(row.id)}
                    >
                      <span className="line-clamp-2 break-words text-sm font-semibold text-foreground">
                        {row.name}
                      </span>
                      <span className="truncate text-xs tabular-nums text-muted-foreground">
                        {formatSavedAt(row.savedAt)}
                      </span>
                      <span
                        className="truncate text-xs text-muted-foreground"
                        title={row.savedByEmail}
                      >
                        {row.savedByEmail}
                      </span>
                    </button>
                    <div
                      className="flex shrink-0 items-center px-2"
                      onClick={(e) => e.stopPropagation()}
                      onKeyDown={(e) => e.stopPropagation()}
                    >
                      <Dropdown
                        placement="auto-end"
                        content={
                          <Menu>
                            {onDownloadReport ? (
                              <Menu.Item onClick={() => onDownloadReport(row.id, row.name)}>
                                Download as PDF
                              </Menu.Item>
                            ) : null}
                            {onDownloadReport && onDeleteReport ? <Menu.Divider /> : null}
                            {onDeleteReport ? (
                              <Menu.Item
                                destructive
                                onClick={() => setPendingDeleteReportId(row.id)}
                              >
                                Delete
                              </Menu.Item>
                            ) : null}
                          </Menu>
                        }
                      >
                        <Button type="ghost" size="small" aria-label="Report actions">
                          <IconDots className="size-4" />
                        </Button>
                      </Dropdown>
                    </div>
                  </div>
                </li>
              );
            })}
          </ul>
        )}
      </div>

      <ConfirmDeleteDialog
        open={pendingDeleteReportId !== null}
        title="Delete report?"
        description="This cannot be undone. The report PDF will be permanently removed from CDF Files."
        onConfirm={() => {
          if (pendingDeleteReportId && onDeleteReport) {
            onDeleteReport(pendingDeleteReportId);
          }
          setPendingDeleteReportId(null);
        }}
        onCancel={() => setPendingDeleteReportId(null)}
      />
    </div>
  );
}
