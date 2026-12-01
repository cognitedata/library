import { Button } from '@cognite/aura/components/button';
import { Loader } from '@cognite/aura/components/loader';
import { MessageResponse } from '@cognite/aura/components/message';
import {
  IconAlertTriangle,
  IconBell,
  IconDownload,
  IconExternalLink,
  IconFileReport,
  IconTool,
} from '@tabler/icons-react';
import type { ComponentType, ReactNode } from 'react';
import { useCallback, useMemo } from 'react';

import { CanvasNameConflictDialog } from '@/components/rca/CanvasNameConflictDialog';
import { RcaCanvasExportProgressDialog } from '@/components/rca/RcaCanvasExportProgressDialog';
import { RCA_REPORT_MARKDOWN_COMPONENTS } from '@/components/rca/rcaReportMarkdownComponents';
import { ValidSourceRefsProvider } from '@/components/rca/SourceRefLink';
import { StreamingActionBar } from '@/components/ui/StreamingText';
import { branding } from '@/config/branding';
import { EvidencePreviewProvider } from '@/contexts/EvidencePreviewProvider';
import { useInvestigationSessionKey } from '@/hooks/useInvestigationSessionKey';
import { useNavigation } from '@/hooks/useNavigation';
import { useRcaCanvasExportViewModel } from '@/hooks/useRcaCanvasExportViewModel';
import { cn } from '@/lib/utils';
import {
  createEmptyParsedEvidence,
  hasAnyParsedEvidence,
  rcaSourceRefAssetsFromEvidence,
  rcaSourceRefInstancesFromEvidence,
} from '@/services/dataRetrievalTypes';
import type { StartingPointNotification } from '@/types/startingPoint';
import { getCuratedEvidenceForCache } from '@/utils/curateEvidence';

function ReportSection({
  icon: Icon,
  title,
  children,
  className,
}: {
  icon?: ComponentType<{ className?: string }>;
  title?: string;
  children: ReactNode;
  className?: string;
}) {
  const showHeading = Icon != null || Boolean(title);

  return (
    <section className={cn('px-6 py-6', className)}>
      {showHeading && (
        <h2 className="mb-3 flex items-center gap-2 text-lg font-semibold text-foreground print:text-black">
          {Icon ? (
            <Icon className="size-4 shrink-0 text-primary print:text-gray-700" aria-hidden />
          ) : null}
          {title}
        </h2>
      )}
      {children}
    </section>
  );
}

function ReportSummaryPanel({
  title,
  generatedAt,
  problemDescription,
  asset,
  notification,
}: {
  title: string;
  generatedAt: string;
  problemDescription: string;
  asset: {
    name: string;
    sourceId?: string;
    space: string;
    externalId: string;
    description?: string;
  };
  notification?: StartingPointNotification;
}) {
  return (
    <section className="space-y-4 px-6 py-5 print:break-inside-avoid">
      <header className="flex items-start gap-3 border-b border-border/60 pb-4 print:border-gray-200">
          <div className="flex size-9 shrink-0 items-center justify-center rounded-md border border-border bg-background print:border-gray-300 print:bg-white">
            <IconFileReport
              className="size-5 text-primary print:text-gray-700"
              aria-hidden
            />
          </div>
          <div className="min-w-0">
            <h1 className="text-xl font-semibold text-foreground print:text-black">
              {title}
            </h1>
            <p className="mt-0.5 text-xs text-muted-foreground print:text-gray-600">
              Generated {generatedAt}
            </p>
          </div>
        </header>

        <div className="space-y-3">
          <div>
            <h2 className="mb-1 flex items-center gap-1.5 text-xs font-semibold uppercase tracking-wide text-muted-foreground print:text-gray-600">
              <IconAlertTriangle className="size-3.5 shrink-0" aria-hidden />
              Problem statement
            </h2>
            <p className="text-sm leading-relaxed text-foreground print:text-black">
              {problemDescription.trim() || '—'}
            </p>
          </div>

          <div>
            <h2 className="mb-1 flex items-center gap-1.5 text-xs font-semibold uppercase tracking-wide text-muted-foreground print:text-gray-600">
              <IconTool className="size-3.5 shrink-0" aria-hidden />
              Asset
            </h2>
            <div className="space-y-0.5 text-sm">
              <p className="font-medium text-foreground print:text-black">{asset.name}</p>
              {asset.sourceId && (
                <p className="text-muted-foreground print:text-gray-600">
                  Source ID: {asset.sourceId}
                </p>
              )}
              <p className="font-mono text-xs text-muted-foreground print:text-gray-500">
                {asset.space}:{asset.externalId}
              </p>
              {asset.description && (
                <p className="text-sm text-muted-foreground print:text-gray-700">
                  {asset.description}
                </p>
              )}
            </div>
          </div>

          {notification ? (
            <div>
              <h2 className="mb-1 flex items-center gap-1.5 text-xs font-semibold uppercase tracking-wide text-muted-foreground print:text-gray-600">
                <IconBell className="size-3.5 shrink-0" aria-hidden />
                Notification
              </h2>
              <div className="space-y-0.5 text-sm">
                <p className="font-medium text-foreground print:text-black">
                  {notification.title || notification.externalId}
                </p>
                {notification.description?.trim() ? (
                  <p className="text-sm text-muted-foreground print:text-gray-700">
                    {notification.description.trim()}
                  </p>
                ) : null}
                {notification.dueDate?.trim() ? (
                  <p className="text-muted-foreground print:text-gray-600">
                    Date: {notification.dueDate.trim()}
                  </p>
                ) : null}
                <p className="font-mono text-xs text-muted-foreground print:text-gray-500">
                  {notification.space}:{notification.externalId}
                </p>
              </div>
            </div>
          ) : null}
        </div>
    </section>
  );
}

export function ReportGeneration() {
  const {
    activeFlow,
    selectedAsset,
    problemDescription,
    startingPoint,
    investigationEvidenceCache,
    removedFromEvidence,
    rcaCache,
    navigate,
  } = useNavigation();

  const sessionKey = useInvestigationSessionKey();
  const rcaText = sessionKey ? rcaCache[sessionKey] : undefined;
  const rawEvidence = sessionKey
    ? (investigationEvidenceCache[sessionKey] ?? createEmptyParsedEvidence())
    : createEmptyParsedEvidence();
  const evidence = sessionKey
    ? getCuratedEvidenceForCache(sessionKey, rawEvidence, removedFromEvidence)
    : createEmptyParsedEvidence();

  const canvasExport = useRcaCanvasExportViewModel({
    startingPoint,
    rcaText,
    evidence,
  });

  const handleOpenIndustrialCanvas = useCallback(() => {
    if (canvasExport.openResultCanvas()) {
      return;
    }

    canvasExport.startCreate();
  }, [canvasExport]);

  const canvasBusyLabel = canvasExport.progress?.message ?? 'Creating canvas…';

  const sourceRefInstances = useMemo(
    () => rcaSourceRefInstancesFromEvidence(evidence),
    [evidence],
  );

  const relatedAssets = useMemo(
    () => rcaSourceRefAssetsFromEvidence(evidence, selectedAsset),
    [evidence, selectedAsset],
  );

  const hasEvidence = useMemo(() => hasAnyParsedEvidence(evidence), [evidence]);

  if (activeFlow !== 'investigation' || !selectedAsset) {
    return (
      <div className="mx-auto flex max-w-3xl flex-col items-center gap-4 p-8 text-center">
        <p className="text-sm text-muted-foreground">
          Start an investigation and complete RCA analysis before exporting a report.
        </p>
        <Button variant="secondary" onClick={() => navigate('landing')}>
          Back to home
        </Button>
      </div>
    );
  }

  if (!rcaText?.trim()) {
    return (
      <div className="mx-auto flex max-w-3xl flex-col items-center gap-4 p-8 text-center">
        <p className="text-sm text-muted-foreground">
          No RCA draft is cached for this asset. Run RCA analysis first.
        </p>
        <Button variant="secondary" onClick={() => navigate('analysis-rca')}>
          Go to RCA analysis
        </Button>
      </div>
    );
  }

  const generatedAt = new Date().toLocaleString(undefined, {
    year: 'numeric',
    month: 'long',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
  });

  return (
    <div className="report-export flex min-h-[calc(100vh-8rem)] flex-col print:block print:h-auto print:min-h-0 print:overflow-visible">
      <div className="report-export-actions flex shrink-0 flex-col gap-2 bg-background px-6 py-4 print:hidden">
        <StreamingActionBar
          text="Your report is ready — download a PDF or create an industrial canvas in Fusion."
          className="gap-4"
        >
          <div className="flex flex-wrap items-center gap-2">
            <Button
              type="button"
              variant="secondary"
              onClick={() => window.print()}
            >
              <IconDownload className="mr-2 size-4" aria-hidden />
              Download PDF
            </Button>
            <Button
              type="button"
              onClick={handleOpenIndustrialCanvas}
              disabled={
                !selectedAsset ||
                canvasExport.isBusy ||
                !hasEvidence
              }
            >
              {canvasExport.isBusy ? (
                <Loader className="mr-2 size-4" aria-hidden />
              ) : (
                <IconExternalLink className="mr-2 size-4" aria-hidden />
              )}
              Open in Industrial Canvas
            </Button>
          </div>
        </StreamingActionBar>

        {!hasEvidence && (
          <p className="text-xs text-muted-foreground">
            Run data retrieval first — the canvas needs files, time series, or
            related equipment to place evidence cards.
          </p>
        )}

        {canvasExport.error && (
          <p className="text-sm text-destructive">
            {canvasExport.error.message}
            {canvasExport.result && (
              <>
                {' '}
                <a
                  href={canvasExport.result.canvasLink}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="font-medium underline"
                >
                  Open canvas in Fusion
                </a>
              </>
            )}
          </p>
        )}

        {canvasExport.populateWarnings.length > 0 && (
          <p className="text-sm text-amber-800">
            {canvasExport.populateWarnings.join(' ')}
          </p>
        )}
      </div>

      <RcaCanvasExportProgressDialog
        open={
          !canvasExport.isConflictDialogOpen &&
          ((canvasExport.isBusy && canvasExport.progress !== null) ||
            Boolean(
              canvasExport.showOpenPrompt && canvasExport.result?.canvasLink
            ))
        }
        progress={canvasExport.isBusy ? canvasExport.progress : null}
        canvasLink={
          canvasExport.showOpenPrompt ? canvasExport.result?.canvasLink : null
        }
        onOpenCanvas={canvasExport.openResultCanvas}
        onDismiss={canvasExport.dismissOpenPrompt}
      />

      <CanvasNameConflictDialog
        open={canvasExport.isConflictDialogOpen}
        canvasName={canvasExport.defaultCanvasName ?? ''}
        conflicts={canvasExport.conflict ?? []}
        canOverwrite={canvasExport.canOverwrite}
        isBusy={canvasExport.isBusy}
        busyLabel={canvasExport.isBusy ? canvasBusyLabel : undefined}
        progress={canvasExport.isBusy ? canvasExport.progress : null}
        onOverwrite={canvasExport.confirmOverwrite}
        onCreateNewName={canvasExport.confirmNewName}
        onCancel={canvasExport.cancelConflict}
      />

      <div
        data-testid="report-export-scroll-region"
        className="report-export-scroll min-h-0 flex-1 overflow-y-auto print:block print:h-auto print:min-h-0 print:max-h-none print:flex-none print:overflow-visible"
      >
        <div className="report-export-document mx-auto max-w-4xl px-6 py-8 print:max-w-none print:px-0 print:py-0">
          <article className="divide-y divide-border rounded-lg border border-border bg-background shadow-sm print:divide-gray-200 print:border-gray-300 print:bg-white print:shadow-none">
            <ReportSummaryPanel
              title={`${branding.productName} Investigation Report`}
              generatedAt={generatedAt}
              problemDescription={problemDescription}
              asset={selectedAsset}
              notification={startingPoint?.notification}
            />

            <ReportSection>
              <div className="prose prose-sm max-w-none text-foreground print:prose-neutral print:text-black">
                <EvidencePreviewProvider>
                  <ValidSourceRefsProvider
                    instances={sourceRefInstances}
                    relatedAssets={relatedAssets}
                    sessionKey={sessionKey}
                  >
                    <MessageResponse
                      components={RCA_REPORT_MARKDOWN_COMPONENTS}
                    >
                      {rcaText}
                    </MessageResponse>
                  </ValidSourceRefsProvider>
                </EvidencePreviewProvider>
              </div>
            </ReportSection>
          </article>
        </div>
      </div>
    </div>
  );
}
