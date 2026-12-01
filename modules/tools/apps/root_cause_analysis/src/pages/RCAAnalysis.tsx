import { Button } from '@cognite/aura/components/button';
import { Loader } from '@cognite/aura/components/loader';
import { MessageResponse } from '@cognite/aura/components/message';
import {
  IconAlertCircle,
  IconArrowRight,
  IconLayoutSidebar,
  IconRefresh,
  IconSparkles,
} from '@tabler/icons-react';
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';

import { DevAgentConversationButton } from '@/components/dev/DevAgentConversationButton';
import { ResizeHandle } from '@/components/layout/ResizeHandle';
import { AgentResolvingLoader } from '@/components/rca/AgentResolvingLoader';
import {
  CauseMapThinkingPanel,
  Iso14224Header,
} from '@/components/rca/CauseMapThinkingPanel';
import { RcaEvidencePanel } from '@/components/rca/RcaEvidencePanel';
import { RCA_REPORT_MARKDOWN_COMPONENTS } from '@/components/rca/rcaReportMarkdownComponents';
import { ValidSourceRefsProvider } from '@/components/rca/SourceRefLink';
import { StreamingActionBar } from '@/components/ui/StreamingText';
import { branding } from '@/config/branding';
import { EvidencePreviewProvider } from '@/contexts/EvidencePreviewProvider';
import { useAskAtlasPaia } from '@/hooks/useAskAtlasPaia';
import { useCauseMapStore } from '@/hooks/useCauseMapStore';
import { useEvidencePreview } from '@/hooks/useEvidencePreview';
import { useOnValueChange } from '@/hooks/useOnValueChange';
import { useInvestigationSessionKey } from '@/hooks/useInvestigationSessionKey';
import { useNavigation } from '@/hooks/useNavigation';
import { useRCAAgent } from '@/hooks/useRCAAgent';
import { useResizablePanel } from '@/hooks/useResizablePanel';
import { createEmptyParsedEvidence, rcaSourceRefAssetsFromEvidence, rcaSourceRefInstancesFromEvidence } from '@/services/dataRetrievalTypes';
import { setRcaPaiaResourceContext } from '@/services/rcaPaiaResourceState';
import { getCauseMapInspectionSnapshot } from '@/stores/causeMapStore';
import { getCuratedEvidenceForCache } from '@/utils/curateEvidence';

function RCAAnalysisContent() {
  const {
    navigate,
    activeFlow,
    selectedAsset,
    problemDescription,
    investigationEvidenceCache,
    removedFromEvidence,
    rcaCache,
    cacheRCA,
    rcaEntryMode,
    clearRcaEntryMode,
    loadEvidenceFromStore,
    loadRcaFromStore,
    clearRcaLayerFromStore,
  } = useNavigation();

  const sessionKey = useInvestigationSessionKey();
  const rawEvidence = sessionKey ? investigationEvidenceCache[sessionKey] : undefined;
  const evidence = useMemo(() => {
    if (!sessionKey || !rawEvidence) return undefined;
    return getCuratedEvidenceForCache(sessionKey, rawEvidence, removedFromEvidence);
  }, [sessionKey, rawEvidence, removedFromEvidence]);

  const memoryCachedRca = sessionKey ? rcaCache[sessionKey] : undefined;

  const isApplyingEntryMode = Boolean(rcaEntryMode);
  const silentHydrateAttemptedRef = useRef(false);
  const evidenceHydrateAttemptedRef = useRef(false);
  const [isHydratingEvidence, setIsHydratingEvidence] = useState(false);

  useOnValueChange(sessionKey, () => {
    evidenceHydrateAttemptedRef.current = false;
    silentHydrateAttemptedRef.current = false;
  });

  useEffect(() => {
    if (activeFlow !== 'investigation' || !sessionKey || rawEvidence || rcaEntryMode) {
      return;
    }
    if (evidenceHydrateAttemptedRef.current) {
      return;
    }

    evidenceHydrateAttemptedRef.current = true;
    let cancelled = false;
    setIsHydratingEvidence(true);

    void (async () => {
      try {
        await loadEvidenceFromStore();
      } finally {
        if (!cancelled) {
          setIsHydratingEvidence(false);
        }
      }
    })();

    return () => {
      cancelled = true;
      setIsHydratingEvidence(false);
    };
  }, [
    activeFlow,
    sessionKey,
    rawEvidence,
    rcaEntryMode,
    loadEvidenceFromStore,
  ]);

  useEffect(() => {
    if (activeFlow !== 'investigation' || !sessionKey) return;

    if (rcaEntryMode) {
      silentHydrateAttemptedRef.current = true;
      const useCached = rcaEntryMode === 'use-cached';

      let cancelled = false;
      void (async () => {
        try {
          if (useCached) {
            await loadRcaFromStore();
          } else {
            await clearRcaLayerFromStore();
          }
        } finally {
          if (!cancelled) {
            clearRcaEntryMode();
          }
        }
      })();

      return () => {
        cancelled = true;
      };
    }

    if (memoryCachedRca || silentHydrateAttemptedRef.current) {
      return;
    }

    silentHydrateAttemptedRef.current = true;
    void loadRcaFromStore();
  }, [
    activeFlow,
    sessionKey,
    rcaEntryMode,
    memoryCachedRca,
    loadRcaFromStore,
    clearRcaLayerFromStore,
    clearRcaEntryMode,
  ]);

  const deferRcaAgent = isApplyingEntryMode;
  const showCachedRcaLoading = isApplyingEntryMode && rcaEntryMode === 'use-cached';

  const { rcaText, conversation, isLoading, progressMessage, error, retry, rcaAgentRunning } =
    useRCAAgent(
    selectedAsset,
    evidence,
    problemDescription,
    deferRcaAgent,
  );

  const {
    canAskAtlas,
    isOpening: isAskAtlasOpening,
    error: askAtlasError,
    openAskAtlas,
    clearError: clearAskAtlasError,
  } = useAskAtlasPaia();

  useLayoutEffect(() => {
    const draftText = rcaText?.trim();
    if (!sessionKey || !draftText) {
      return;
    }

    if (memoryCachedRca?.trim() !== draftText) {
      cacheRCA(sessionKey, draftText);
    }

    setRcaPaiaResourceContext({ sessionKey, rcaText: draftText });
  }, [sessionKey, rcaText, memoryCachedRca, cacheRCA]);

  const handleExportReport = useCallback(() => {
    const draftText = rcaText?.trim();
    if (sessionKey && draftText) {
      cacheRCA(sessionKey, draftText);
    }
    navigate('report-generation');
  }, [sessionKey, rcaText, cacheRCA, navigate]);

  const askAtlasReady = Boolean(sessionKey && rcaText?.trim());

  const handleAskAtlas = useCallback(async () => {
    if (!askAtlasReady || !sessionKey || !rcaText?.trim()) {
      return;
    }

    clearAskAtlasError();
    try {
      await openAskAtlas({ sessionKey, rcaText });
    } catch {
      // Error state is stored on the hook for inline display.
    }
  }, [askAtlasReady, sessionKey, rcaText, openAskAtlas, clearAskAtlasError]);

  const handleRcaRetry = useCallback(() => {
    if (activeFlow === 'investigation') {
      void clearRcaLayerFromStore().then(() => retry());
      return;
    }
    retry();
  }, [activeFlow, clearRcaLayerFromStore, retry]);

  const sourceRefInstances = useMemo(
    () => (evidence ? rcaSourceRefInstancesFromEvidence(evidence) : {}),
    [evidence],
  );

  const relatedAssets = useMemo(
    () =>
      rcaSourceRefAssetsFromEvidence(
        evidence ?? createEmptyParsedEvidence(),
        selectedAsset,
      ),
    [evidence, selectedAsset],
  );

  const { levels: causeMapLevels } = useCauseMapStore();
  const inspectionLevels = getCauseMapInspectionSnapshot(sessionKey ?? undefined);

  const [isCauseMapOpen, setIsCauseMapOpen] = useState(true);
  const { preview, closePreview } = useEvidencePreview();

  const {
    width: causeMapWidth,
    isResizing: isCauseMapResizing,
    resizeRef: causeMapResizeRef,
    startResize: startCauseMapResize,
    resizeBy: resizeCauseMapBy,
  } = useResizablePanel({
    minWidth: 260,
    maxWidth: 520,
    defaultWidth: 340,
    storageKey: 'rca-causemap-sidebar-width',
    resizeFrom: 'right',
  });

  const {
    width: evidenceWidth,
    isResizing: isEvidenceResizing,
    resizeRef: evidenceResizeRef,
    startResize: startEvidenceResize,
    resizeBy: resizeEvidenceBy,
  } = useResizablePanel({
    minWidth: 280,
    maxWidth: 560,
    defaultWidth: 360,
    storageKey: 'rca-evidence-sidebar-width',
    resizeFrom: 'left',
  });

  const showSidePanels = isLoading || showCachedRcaLoading || (!isLoading && !error);

  if (activeFlow !== 'investigation' || !selectedAsset) {
    return (
      <div className="mx-auto flex max-w-3xl flex-col items-center gap-4 p-8 text-center">
        <p className="text-sm text-muted-foreground">
          Start an investigation and complete data retrieval before RCA analysis.
        </p>
        <Button variant="secondary" onClick={() => navigate('incident')}>
          Back to intake
        </Button>
      </div>
    );
  }

  if (isHydratingEvidence) {
    return (
      <div className="flex flex-1 items-center justify-center gap-3 p-8 text-sm text-muted-foreground">
        <Loader size={16} />
        Loading saved evidence…
      </div>
    );
  }

  if (!rawEvidence) {
    return (
      <div className="mx-auto flex max-w-3xl flex-col items-center gap-4 p-8 text-center">
        <p className="text-sm text-muted-foreground">
          No evidence corpus cached for this asset. Run data retrieval first.
        </p>
        <Button variant="secondary" onClick={() => navigate('data-retrieval')}>
          Go to data retrieval
        </Button>
      </div>
    );
  }

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-hidden bg-background">
      {!isLoading && !error && rcaText && (
        <StreamingActionBar
          text="RCA draft ready for review — proceed to export when satisfied."
          className="shrink-0 bg-background px-6 py-4"
        >
          <Button onClick={handleExportReport}>
            Export &amp; share RCA
            <IconArrowRight className="ml-2 h-4 w-4" aria-hidden />
          </Button>
        </StreamingActionBar>
      )}

      <div className="flex min-h-0 flex-1 overflow-hidden px-6">
        {showSidePanels && isCauseMapOpen && (
          <div
            className="relative flex h-full min-h-0 shrink-0 flex-col overflow-hidden border-r border-border bg-muted/20"
            style={{ width: causeMapWidth }}
          >
            <Iso14224Header
              className="bg-muted/10"
              onClose={() => setIsCauseMapOpen(false)}
            />
            <div className="min-h-0 flex-1 overflow-y-auto px-3 pt-2 pb-4">
              {isLoading || showCachedRcaLoading ? (
                <CauseMapThinkingPanel
                  variant="live"
                  levels={causeMapLevels}
                  isLoading
                  rcaAgentRunning={rcaAgentRunning}
                  className="border-0 rounded-none bg-transparent px-0 shadow-none"
                />
              ) : inspectionLevels && inspectionLevels.length > 0 ? (
                <CauseMapThinkingPanel
                  variant="inspect"
                  levels={inspectionLevels}
                  isLoading={false}
                  rcaAgentRunning={false}
                  className="border-0 rounded-none bg-transparent px-0 shadow-none"
                />
              ) : (
                <p className="px-1 py-4 text-xs text-muted-foreground italic">
                  No cause map data.
                </p>
              )}
            </div>

            <ResizeHandle
              ref={causeMapResizeRef}
              label="Resize cause map"
              edge="right"
              isResizing={isCauseMapResizing}
              onMouseDown={startCauseMapResize}
              onResizeBy={resizeCauseMapBy}
              className="hover:bg-blue-400/30"
              activeClassName="bg-blue-400/40"
            />
          </div>
        )}

        <div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden">
          {(isLoading || showCachedRcaLoading) && (
            <div className="min-h-0 flex-1 overflow-y-auto bg-background p-6">
              <div className="mx-auto flex w-full max-w-4xl flex-col">
                <div className="rounded-lg border border-border bg-background p-6">
                  {showCachedRcaLoading ? (
                    <div className="flex items-center justify-center gap-3 py-16 text-sm text-muted-foreground">
                      <Loader size={16} />
                      Loading saved RCA…
                    </div>
                  ) : (
                    <>
                      <div className="animate-pulse space-y-5">
                        <div className="h-4 w-2/5 rounded bg-muted/35" />
                        <div className="space-y-2.5">
                          <div className="h-3 w-full rounded bg-muted/25" />
                          <div className="h-3 w-4/5 rounded bg-muted/25" />
                        </div>
                      </div>

                      <AgentResolvingLoader
                        message={progressMessage}
                        statusMessages={[
                          'Analyzing failure modes…',
                          'Classifying root causes…',
                          'Cross-referencing ISO 14224…',
                          `Running ${branding.agent.displayName}…`,
                          'Compiling RCA report…',
                        ]}
                      />

                      <div className="animate-pulse space-y-5">
                        <div className="h-4 w-1/3 rounded bg-muted/35" />
                        <div className="space-y-2.5">
                          <div className="h-3 w-full rounded bg-muted/25" />
                          <div className="h-3 w-3/4 rounded bg-muted/25" />
                        </div>
                      </div>
                    </>
                  )}
                </div>
              </div>
            </div>
          )}

          {!isLoading && !showCachedRcaLoading && error && (
            <div className="flex min-h-0 flex-1 items-center justify-center overflow-y-auto p-8">
              <div className="flex w-full max-w-md flex-col items-center gap-4 rounded-lg border border-destructive/30 bg-destructive/10 p-6">
                <IconAlertCircle className="h-8 w-8 text-destructive/70" aria-hidden />
                <p className="text-center text-sm text-muted-foreground">{error.message}</p>
                <Button variant="secondary" onClick={handleRcaRetry}>
                  <IconRefresh className="mr-2 h-4 w-4" aria-hidden />
                  Retry
                </Button>
              </div>
            </div>
          )}

          {!isLoading && !showCachedRcaLoading && !error && (
            <main
              data-testid="rca-report-scroll-region"
              className="min-h-0 flex-1 overflow-y-auto p-6"
            >
              <div className="mx-auto max-w-4xl">
                {rcaText && (
                  <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
                    {!isCauseMapOpen && (
                      <Button variant="secondary" onClick={() => setIsCauseMapOpen(true)}>
                        <IconLayoutSidebar className="mr-2 h-4 w-4" aria-hidden />
                        Cause map details
                      </Button>
                    )}
                    <div className="ml-auto flex flex-wrap items-center gap-2">
                      <DevAgentConversationButton
                        conversation={conversation}
                        title="RCA analysis conversation"
                      />
                      {canAskAtlas && (
                        <Button
                          variant="secondary"
                          onClick={() => void handleAskAtlas()}
                          disabled={isAskAtlasOpening || !askAtlasReady}
                          title={
                            askAtlasReady
                              ? 'Open Atlas to discuss this RCA draft'
                              : 'A completed RCA draft is required before opening Atlas'
                          }
                        >
                          <IconSparkles className="mr-2 h-4 w-4" aria-hidden />
                          Ask Atlas
                        </Button>
                      )}
                      <Button variant="secondary" onClick={retry}>
                        <IconRefresh className="mr-2 h-4 w-4" aria-hidden />
                        Re-run analysis
                      </Button>
                    </div>
                  </div>
                )}
                {askAtlasError && (
                  <p className="mb-3 text-sm text-destructive" role="alert">
                    {askAtlasError.message}
                  </p>
                )}
                <div className="rounded-lg border border-border bg-background p-6">
                  {rcaText ? (
                    <div className="prose prose-sm max-w-none text-foreground/90">
                      <ValidSourceRefsProvider
                        instances={sourceRefInstances}
                        relatedAssets={relatedAssets}
                        sessionKey={sessionKey}
                      >
                        <MessageResponse components={RCA_REPORT_MARKDOWN_COMPONENTS}>
                          {rcaText}
                        </MessageResponse>
                      </ValidSourceRefsProvider>
                    </div>
                  ) : (
                    <p className="py-8 text-center text-sm text-muted-foreground">
                      No analysis results available.
                    </p>
                  )}
                </div>
              </div>
            </main>
          )}
        </div>

        {showSidePanels && preview && (
          <RcaEvidencePanel
            width={evidenceWidth}
            resizeRef={evidenceResizeRef}
            startResize={startEvidenceResize}
            onResizeBy={resizeEvidenceBy}
            isResizing={isEvidenceResizing}
            onClose={closePreview}
          />
        )}
      </div>
    </div>
  );
}

export function RCAAnalysis() {
  return (
    <EvidencePreviewProvider>
      <RCAAnalysisContent />
    </EvidencePreviewProvider>
  );
}
