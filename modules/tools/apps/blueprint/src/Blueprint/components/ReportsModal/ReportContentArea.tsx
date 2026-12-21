import { ReportGenerationLoading } from "@/Blueprint/components/ReportsModal/ReportGenerationLoading";
import { ReportMarkdownEditor } from "@/Blueprint/components/ReportsModal/ReportMarkdownEditor";
import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import {
  reportMarkdownClassName,
  reportMessageComponents,
} from "@/Blueprint/reports/reportMarkdownClassName";
import { useReportMarkdown } from "@/Blueprint/reports/useSavedReports";
import { MessageResponse } from "@/components/markdown/MessageResponse";
import { formatSavedAt } from "@/utils/datetime";
import { cn } from "@/utils/ui";
import { Button } from "@cognite/cogs.js";
import { IconFiles } from "@tabler/icons-react";
import { useEffect, useRef, useState } from "react";

export type ReportContentAreaProps = {
  agentConfigured: boolean;
  blueprintName: string;
  /** Draft markdown while editing an unsaved generated report */
  draftMarkdown: string | null;
  onDraftChange: (markdown: string) => void;
  draftBaseline: string | null;
  isGenerating: boolean;
  generationProgress: string | null;
  generationError: string | null;
  selectedSaved: SavedBlueprintReport | null;
  onRequestCreateNew: () => void;
  onRequestSave: () => void;
  onRequestCancelDraft: () => void;
};

function SavedReportBody({ report }: { report: SavedBlueprintReport }) {
  const { data: markdown, isLoading, isError, error } = useReportMarkdown(report.id);

  return (
    <div className="min-h-0 flex-1 overflow-y-auto p-5 [scrollbar-gutter:stable]">
      {isLoading ? (
        <p className="text-sm text-muted-foreground">Loading report…</p>
      ) : isError ? (
        <p className="text-sm text-destructive">
          {error instanceof Error ? error.message : "Could not load report."}
        </p>
      ) : (
        <MessageResponse
          className={cn(reportMarkdownClassName, "min-h-0 w-full max-w-full")}
          components={reportMessageComponents}
        >
          {markdown ?? ""}
        </MessageResponse>
      )}
    </div>
  );
}

export function ReportContentArea({
  agentConfigured,
  blueprintName,
  draftMarkdown,
  onDraftChange,
  draftBaseline,
  isGenerating,
  generationProgress,
  generationError,
  selectedSaved,
  onRequestCreateNew,
  onRequestSave,
  onRequestCancelDraft,
}: ReportContentAreaProps) {
  const draftDirty =
    draftMarkdown !== null && draftBaseline !== null && draftMarkdown !== draftBaseline;

  const [draftView, setDraftView] = useState<"preview" | "edit">("preview");
  const hadDraftRef = useRef(false);

  useEffect(() => {
    const hasDraft = draftMarkdown !== null;
    if (hasDraft && !hadDraftRef.current) {
      setDraftView("preview");
    }
    hadDraftRef.current = hasDraft;
  }, [draftMarkdown]);

  if (!agentConfigured) {
    return (
      <div className="flex min-h-0 flex-1 flex-col items-center justify-center gap-3 p-8 text-center">
        <p className="m-0 max-w-md text-sm text-muted-foreground">
          Configure <code className="text-xs">agent.externalId</code> in the{" "}
          <code className="text-xs">blueprint_config</code> node to generate reports.
        </p>
      </div>
    );
  }

  if (isGenerating) {
    return (
      <ReportGenerationLoading
        blueprintName={blueprintName}
        generationProgress={generationProgress}
      />
    );
  }

  if (generationError) {
    return (
      <div className="flex min-h-0 flex-1 flex-col items-center justify-center gap-4 p-8 text-center">
        <p className="m-0 max-w-md text-sm text-destructive">{generationError}</p>
        <Button type="secondary" onClick={onRequestCreateNew}>
          Try again
        </Button>
      </div>
    );
  }

  if (draftMarkdown !== null) {
    return (
      <div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden">
        <div className="flex min-h-0 flex-shrink-0 flex-nowrap items-start justify-between gap-3 border-b border-border px-4 py-3">
          <div className="min-w-0 flex-1">
            <h3 className="m-0 text-sm font-semibold text-foreground">New report</h3>
            <p className="mt-1 text-xs text-muted-foreground">
              Review in Reading view. Switch to Edit text only if you want to change the wording.
              Nothing is stored until you save.
              {draftDirty ? (
                <span className="font-medium text-foreground"> Unsaved edits.</span>
              ) : null}
            </p>
            <div
              className="mt-2 flex w-fit gap-1 rounded-md border border-border bg-muted/40 p-0.5"
              role="tablist"
              aria-label="Report display mode"
            >
              <Button
                role="tab"
                type={draftView === "preview" ? "secondary" : "ghost"}
                size="small"
                aria-selected={draftView === "preview"}
                onClick={() => setDraftView("preview")}
              >
                Reading view
              </Button>
              <Button
                role="tab"
                type={draftView === "edit" ? "secondary" : "ghost"}
                size="small"
                aria-selected={draftView === "edit"}
                onClick={() => setDraftView("edit")}
              >
                Edit text
              </Button>
            </div>
          </div>
          <div className="flex shrink-0 items-center gap-2 self-center">
            <Button type="ghost" size="small" onClick={onRequestCancelDraft}>
              Cancel
            </Button>
            <Button
              type="primary"
              size="small"
              onClick={onRequestSave}
              disabled={!draftMarkdown.trim()}
            >
              Save
            </Button>
          </div>
        </div>
        <div className="flex min-h-0 flex-1 flex-col overflow-hidden p-4">
          {draftView === "preview" ? (
            <div className="min-h-0 flex-1 overflow-y-auto rounded-md border border-border bg-card p-5 [scrollbar-gutter:stable]">
              <MessageResponse
                className={cn(reportMarkdownClassName, "min-h-0 w-full max-w-full")}
                components={reportMessageComponents}
              >
                {draftMarkdown}
              </MessageResponse>
            </div>
          ) : (
            <div className="flex min-h-0 flex-1 flex-col gap-2">
              <p className="m-0 text-xs text-muted-foreground">
                Technical view: you will see symbols used for formatting (for example stars for
                emphasis). Switch back to Reading view anytime.
              </p>
              <ReportMarkdownEditor
                className="min-h-0 flex-1"
                value={draftMarkdown}
                onChange={onDraftChange}
              />
            </div>
          )}
        </div>
      </div>
    );
  }

  if (selectedSaved) {
    return (
      <div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden">
        <div className="flex-shrink-0 border-b border-border px-4 py-3">
          <h3 className="m-0 text-sm font-semibold text-foreground">{selectedSaved.name}</h3>
          <p className="mt-1 text-xs text-muted-foreground">
            {formatSavedAt(selectedSaved.savedAt)} · {selectedSaved.savedByEmail} ·{" "}
            {selectedSaved.blueprintName || blueprintName}
          </p>
        </div>
        <SavedReportBody report={selectedSaved} />
      </div>
    );
  }

  return (
    <div className="flex min-h-0 flex-1 flex-col items-center justify-center gap-4 p-8 text-center">
      <IconFiles className="size-10 text-muted-foreground" aria-hidden />
      <div>
        <p className="m-0 text-sm font-medium text-foreground">No report selected</p>
        <p className="mx-auto mt-2 max-w-md text-sm text-muted-foreground">
          Select a saved report from the list or generate a new one. Use Find in page (Ctrl+F / ⌘F)
          to search within an open report.
        </p>
        <p className="mx-auto mt-3 max-w-md text-sm text-muted-foreground">
          Reports capture a snapshot of the current rule evaluation for this blueprint. You can
          compare reports over time, or download and share them with others.
        </p>
      </div>
      <Button type="primary" onClick={onRequestCreateNew}>
        Generate new report
      </Button>
    </div>
  );
}
