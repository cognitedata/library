import { useBlueprintAgentId } from "@/Blueprint/agent/agent-availability-context";
import { BLUEPRINT_REPORT_TOOLS } from "@/Blueprint/agent/blueprintTools";
import { EMPTY_AGENT_REPLY_ERROR } from "@/Blueprint/agent/useAgentChat";
import { ConfirmNavigationDialog } from "@/Blueprint/components/ReportsModal/ConfirmNavigationDialog";
import { ReportContentArea } from "@/Blueprint/components/ReportsModal/ReportContentArea";
import { ReportsSidebar } from "@/Blueprint/components/ReportsModal/ReportsSidebar";
import { useBlueprintAgentChat } from "@/Blueprint/providers/BlueprintAgentChatContext";
import { SaveBlueprintReportDialog } from "@/Blueprint/reports/SaveBlueprintReportDialog";
import { defaultBlueprintReportName } from "@/Blueprint/reports/defaultBlueprintReportName";
import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import {
  useDeleteReport,
  useDownloadReport,
  useSavedReports,
} from "@/Blueprint/reports/useSavedReports";
import { useToast } from "@/components/Toast";
import { loadCustomerReportGenerationPrompt } from "@/config/loadCustomerConfig";
import { Button, Modal } from "@cognite/cogs.js";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";

export type ReportsModalProps = {
  visible: boolean;
  onClose: () => void;
  blueprintExternalId: string;
  blueprintName: string;
  savedByEmail: string;
};

export function ReportsModal({
  visible,
  onClose,
  blueprintExternalId,
  blueprintName,
  savedByEmail,
}: ReportsModalProps) {
  const chat = useBlueprintAgentChat();
  const agentConfigured = Boolean(useBlueprintAgentId());
  const { showToast } = useToast();
  const {
    data: reports = [],
    isLoading,
    isError,
    isFetching,
    refetch,
  } = useSavedReports(blueprintExternalId);
  const deleteReportMutation = useDeleteReport();
  const downloadReportMutation = useDownloadReport();

  const [searchQuery, setSearchQuery] = useState("");
  const [selectedReportId, setSelectedReportId] = useState<string | null>(null);
  const [draftMarkdown, setDraftMarkdown] = useState<string | null>(null);
  const [draftBaseline, setDraftBaseline] = useState<string | null>(null);
  const [isGenerating, setIsGenerating] = useState(false);
  const [generationError, setGenerationError] = useState<string | null>(null);
  const [saveDialogOpen, setSaveDialogOpen] = useState(false);
  const [confirmDiscardOpen, setConfirmDiscardOpen] = useState(false);
  const pendingAfterDiscardRef = useRef<(() => void) | null>(null);
  // The report just saved here: it shows even before any list holds it.
  const [justSaved, setJustSaved] = useState<SavedBlueprintReport | null>(null);

  const selectedSaved = useMemo(
    () =>
      reports.find((r) => r.id === selectedReportId) ??
      (justSaved && justSaved.id === selectedReportId ? justSaved : null),
    [reports, selectedReportId, justSaved]
  );

  const draftDirty =
    draftMarkdown !== null && draftBaseline !== null && draftMarkdown !== draftBaseline;

  const resetPanelState = useCallback(() => {
    setSearchQuery("");
    setSelectedReportId(null);
    setDraftMarkdown(null);
    setDraftBaseline(null);
    setGenerationError(null);
    setIsGenerating(false);
    setSaveDialogOpen(false);
    pendingAfterDiscardRef.current = null;
    setConfirmDiscardOpen(false);
    setJustSaved(null);
  }, []);

  useEffect(() => {
    if (!visible) {
      resetPanelState();
    }
  }, [visible, resetPanelState]);

  const requestDiscardThen = useCallback(
    (next: () => void) => {
      if (!draftDirty) {
        next();
        return;
      }
      pendingAfterDiscardRef.current = next;
      setConfirmDiscardOpen(true);
    },
    [draftDirty]
  );

  const handleConfirmDiscard = useCallback(() => {
    const fn = pendingAfterDiscardRef.current;
    pendingAfterDiscardRef.current = null;
    setConfirmDiscardOpen(false);
    fn?.();
  }, []);

  const handleCancelDiscard = useCallback(() => {
    pendingAfterDiscardRef.current = null;
    setConfirmDiscardOpen(false);
  }, []);

  const handleModalCloseRequest = useCallback(() => {
    requestDiscardThen(() => {
      onClose();
    });
  }, [requestDiscardThen, onClose]);

  const handleSelectReport = useCallback(
    (id: string) => {
      requestDiscardThen(() => {
        setSelectedReportId(id);
        setDraftMarkdown(null);
        setDraftBaseline(null);
        setGenerationError(null);
      });
    },
    [requestDiscardThen]
  );

  const runGenerateReport = useCallback(async () => {
    setGenerationError(null);
    setIsGenerating(true);
    try {
      const session = chat.createSession(BLUEPRINT_REPORT_TOOLS);
      const result = await session.sendRawMessage(loadCustomerReportGenerationPrompt());
      if (!result.success) {
        setGenerationError(result.error);
        return;
      }
      if (!result.text.trim()) {
        setGenerationError(EMPTY_AGENT_REPLY_ERROR);
        return;
      }
      setDraftMarkdown(result.text);
      setDraftBaseline(result.text);
      setSelectedReportId(null);
    } finally {
      setIsGenerating(false);
    }
  }, [chat]);

  const handleCreateNew = useCallback(() => {
    if (!agentConfigured) return;
    requestDiscardThen(() => {
      setSelectedReportId(null);
      setDraftMarkdown(null);
      setDraftBaseline(null);
      setGenerationError(null);
      void runGenerateReport();
    });
  }, [agentConfigured, requestDiscardThen, runGenerateReport]);

  const handleCancelDraft = useCallback(() => {
    requestDiscardThen(() => {
      setDraftMarkdown(null);
      setDraftBaseline(null);
      setGenerationError(null);
    });
  }, [requestDiscardThen]);

  const handleSavedWithReport = useCallback(
    (report: SavedBlueprintReport) => {
      setJustSaved(report);
      setSelectedReportId(report.id);
      setSaveDialogOpen(false);
      setDraftMarkdown(null);
      setDraftBaseline(null);
      showToast({
        title: `Saved report "${report.name}"`,
        message: "The report appears in this list and under Reports in the app navigation.",
        variant: "success",
      });
    },
    [showToast]
  );

  const handleDownloadReport = useCallback(
    (reportId: string, reportName: string) => {
      downloadReportMutation.mutate(
        { reportId, reportName },
        {
          onError: (error) => {
            showToast({
              title: "Download failed",
              message: error instanceof Error ? error.message : "Could not download report as PDF.",
              variant: "error",
            });
          },
        }
      );
    },
    [downloadReportMutation, showToast]
  );

  const handleDeleteReport = useCallback(
    (reportId: string) => {
      if (selectedReportId === reportId) {
        setSelectedReportId(null);
      }
      setJustSaved((saved) => (saved?.id === reportId ? null : saved));
      const name = reports.find((r) => r.id === reportId)?.name;
      deleteReportMutation.mutate({ id: reportId, name });
    },
    [selectedReportId, deleteReportMutation, reports]
  );

  useEffect(() => {
    if (!visible) return undefined;
    const onKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key === "s") {
        if (draftMarkdown?.trim()) {
          e.preventDefault();
          setSaveDialogOpen(true);
        }
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [visible, draftMarkdown]);

  const saveDefaultName = useMemo(
    () => defaultBlueprintReportName(draftMarkdown ?? ""),
    [draftMarkdown]
  );

  const createDisabled = !agentConfigured || isGenerating;

  return (
    <>
      <Modal
        visible={visible}
        onCancel={handleModalCloseRequest}
        title="Reports"
        width={1400}
        footer={[
          <Button key="close" type="ghost" onClick={handleModalCloseRequest}>
            Close
          </Button>,
        ]}
      >
        <div className="flex h-[min(68vh,calc(100vh-8rem))] min-h-[320px] max-h-[calc(100vh-8rem)] overflow-hidden rounded-md border border-border bg-background">
          <ReportsSidebar
            reports={reports}
            isLoading={isLoading}
            loadFailed={isError}
            isRefreshing={isFetching && !isLoading}
            onRetry={() => void refetch()}
            selectedId={selectedReportId}
            draftActive={draftMarkdown !== null}
            searchQuery={searchQuery}
            onSearchChange={setSearchQuery}
            onSelectReport={handleSelectReport}
            onCreateNew={handleCreateNew}
            createDisabled={createDisabled}
            onDownloadReport={handleDownloadReport}
            onDeleteReport={handleDeleteReport}
          />
          <div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden">
            <ReportContentArea
              agentConfigured={agentConfigured}
              blueprintName={blueprintName}
              draftMarkdown={draftMarkdown}
              onDraftChange={setDraftMarkdown}
              draftBaseline={draftBaseline}
              isGenerating={isGenerating}
              generationProgress={chat.progress}
              generationError={generationError}
              selectedSaved={draftMarkdown !== null ? null : selectedSaved}
              onRequestCreateNew={handleCreateNew}
              onRequestSave={() => setSaveDialogOpen(true)}
              onRequestCancelDraft={handleCancelDraft}
            />
          </div>
        </div>
      </Modal>

      <ConfirmNavigationDialog
        open={confirmDiscardOpen}
        title="Discard unsaved changes?"
        description="Your edits to this generated report will be lost."
        confirmLabel="Discard"
        cancelLabel="Keep editing"
        onConfirm={handleConfirmDiscard}
        onCancel={handleCancelDiscard}
      />

      <SaveBlueprintReportDialog
        open={saveDialogOpen}
        onOpenChange={setSaveDialogOpen}
        markdown={draftMarkdown ?? ""}
        blueprintExternalId={blueprintExternalId}
        blueprintName={blueprintName}
        savedByEmail={savedByEmail}
        defaultName={saveDefaultName}
        onSaved={handleSavedWithReport}
      />
    </>
  );
}
