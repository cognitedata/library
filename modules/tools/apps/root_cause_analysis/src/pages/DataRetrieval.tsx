import { useCogniteSdk } from '@cognite/app-sdk/react';
import { Button } from '@cognite/aura/components/button';
import { Loader } from '@cognite/aura/components/loader';
import { IconAlertCircle, IconRefresh } from '@tabler/icons-react';
import { useEffect, useMemo, useRef, useState, type CSSProperties } from 'react';

import { DevAgentConversationButton } from '@/components/dev/DevAgentConversationButton';
import { EvidencePreviewPanel } from '@/components/evidence/EvidencePreviewPanel';
import { EvidenceTabBar } from '@/components/evidence/EvidenceTabBar';
import {
  EvidenceWorkbench,
  type EvidenceTab,
} from '@/components/evidence/EvidenceWorkbench';
import { InvestigationStartingPointBlock } from '@/components/investigation/InvestigationStartingPointBlock';
import { StartRCAButton } from '@/components/investigation/StartRCAButton';
import { AgentAvailabilityAlert } from '@/components/layout/AgentAvailabilityAlert';
import { StreamingActionBar } from '@/components/ui/StreamingText';
import { EvidencePreviewProvider } from '@/contexts/EvidencePreviewProvider';
import { useAgentAvailability } from '@/hooks/useAgentAvailability';
import { useOnValueChange } from '@/hooks/useOnValueChange';
import { useEvidencePreview } from '@/hooks/useEvidencePreview';
import { useEvidenceRetrieval } from '@/hooks/useEvidenceRetrieval';
import { useInvestigationSessionKey } from '@/hooks/useInvestigationSessionKey';
import { useNavigation } from '@/hooks/useNavigation';
import { enrichEvidence } from '@/services/enrichEvidence';
import { getCuratedEvidenceForCache } from '@/utils/curateEvidence';

const DATA_RETRIEVAL_INSTRUCTION =
  'Review evidence, open previews, and remove items you do not want in the RCA or canvas export.';

const DATA_RETRIEVAL_CONTENT_MAX_WIDTH = '72rem';

function dataRetrievalContentColumnStyle(previewOpen: boolean): CSSProperties {
  return previewOpen
    ? {
        width: DATA_RETRIEVAL_CONTENT_MAX_WIDTH,
        maxWidth: DATA_RETRIEVAL_CONTENT_MAX_WIDTH,
        minWidth: DATA_RETRIEVAL_CONTENT_MAX_WIDTH,
      }
    : {
        width: '100%',
        maxWidth: DATA_RETRIEVAL_CONTENT_MAX_WIDTH,
      };
}

function dataRetrievalLoadingMessage(
  isHydratingCachedEvidence: boolean,
  isSilentHydrating: boolean,
): string {
  if (isHydratingCachedEvidence || isSilentHydrating) {
    return 'Loading saved evidence…';
  }
  return 'Running data retrieval agent…';
}

function DataRetrievalContent() {
  const {
    activeFlow,
    startingPoint,
    selectedAsset,
    problemDescription,
    navigate,
    setInvestigationEvidence,
    removedFromEvidence,
    investigationEvidenceCache,
    evidenceEntryMode,
    clearEvidenceEntryMode,
    loadEvidenceFromStore,
    clearEvidenceAndRcaLayers,
  } = useNavigation();
  const { preview } = useEvidencePreview();
  const sdk = useCogniteSdk();
  const {
    data: agentAvailability,
    isError: isAgentAvailabilityError,
    error: agentAvailabilityQueryError,
    isFetching: isCheckingAgents,
    refetch: refetchAgentAvailability,
  } = useAgentAvailability();
  const [activeTab, setActiveTab] = useState<EvidenceTab>('files');
  const [showRemovedByScope, setShowRemovedByScope] = useState<
    Record<string, Partial<Record<EvidenceTab, boolean>>>
  >({});
  const [evidenceRefreshKey, setEvidenceRefreshKey] = useState(0);

  const isHydratingCachedEvidence = evidenceEntryMode === 'use-cached';
  const sessionKey = useInvestigationSessionKey();
  const memoryCached = sessionKey ? investigationEvidenceCache[sessionKey] : undefined;
  const silentHydrateAttemptedRef = useRef(false);
  const skipSilentHydrateRef = useRef(false);
  const [isSilentHydrating, setIsSilentHydrating] = useState(false);

  useOnValueChange(sessionKey, () => {
    silentHydrateAttemptedRef.current = false;
    skipSilentHydrateRef.current = false;
  });

  useEffect(() => {
    if (activeFlow !== 'investigation' || !evidenceEntryMode) return;

    const useCached = evidenceEntryMode === 'use-cached';

    let cancelled = false;
    void (async () => {
      try {
        if (useCached) {
          await loadEvidenceFromStore();
        } else {
          skipSilentHydrateRef.current = true;
          await clearEvidenceAndRcaLayers();
          if (!cancelled) setEvidenceRefreshKey((key) => key + 1);
        }
      } finally {
        clearEvidenceEntryMode();
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [
    activeFlow,
    evidenceEntryMode,
    clearEvidenceEntryMode,
    loadEvidenceFromStore,
    clearEvidenceAndRcaLayers,
  ]);

  useEffect(() => {
    if (activeFlow !== 'investigation' || !sessionKey || evidenceEntryMode) return;
    if (memoryCached || silentHydrateAttemptedRef.current) return;
    if (skipSilentHydrateRef.current) {
      skipSilentHydrateRef.current = false;
      return;
    }

    silentHydrateAttemptedRef.current = true;
    let cancelled = false;
    setIsSilentHydrating(true);

    void (async () => {
      try {
        await loadEvidenceFromStore();
      } finally {
        if (!cancelled) {
          setIsSilentHydrating(false);
        }
      }
    })();

    return () => {
      cancelled = true;
      setIsSilentHydrating(false);
    };
  }, [activeFlow, sessionKey, evidenceEntryMode, memoryCached, loadEvidenceFromStore]);

  const retrievalContext = useMemo(() => {
    if (!selectedAsset) return null;
    return {
      assetSpace: selectedAsset.space,
      assetExternalId: selectedAsset.externalId,
      problemDescription,
    };
  }, [selectedAsset, problemDescription]);

  const skipAgentFetch = Boolean(memoryCached || isHydratingCachedEvidence || isSilentHydrating);
  const shouldRunAgent = Boolean(retrievalContext) && !skipAgentFetch;
  const agentsUnavailable =
    isAgentAvailabilityError || (agentAvailability != null && !agentAvailability.ok);

  const { data: retrievalResult, conversation: agentConversation, isLoading, error, refetch, isFetching } =
    useEvidenceRetrieval(skipAgentFetch ? null : retrievalContext, {
      enabled: !skipAgentFetch && !agentsUnavailable,
      refreshKey: evidenceRefreshKey,
    });

  const data = retrievalResult?.evidence;

  // A refresh re-runs enrichment even when the refetched data is structurally identical.
  const enrichmentRequest = useMemo(
    () => (data && sessionKey && sdk ? { data, sessionKey, sdk, refreshKey: evidenceRefreshKey } : null),
    [data, sessionKey, sdk, evidenceRefreshKey],
  );

  useEffect(() => {
    if (!enrichmentRequest) return;
    const { data: evidence, sessionKey: key, sdk: client } = enrichmentRequest;

    void enrichEvidence(client, evidence).then((enriched) => {
      setInvestigationEvidence(key, enriched);
    });
  }, [enrichmentRequest, setInvestigationEvidence]);

  if (activeFlow !== 'investigation' || !selectedAsset || !sessionKey) {
    return (
      <div className="mx-auto flex max-w-3xl flex-col items-center gap-4 p-8 text-center">
        <p className="text-sm text-muted-foreground">
          Start an investigation and select an asset before gathering evidence.
        </p>
        <Button variant="secondary" onClick={() => navigate('incident')}>
          Back to intake
        </Button>
      </div>
    );
  }

  const displayEvidence = investigationEvidenceCache[sessionKey] ?? data;
  const curated = displayEvidence
    ? getCuratedEvidenceForCache(sessionKey, displayEvidence, removedFromEvidence)
    : null;
  const curationScope = `${sessionKey}:${evidenceRefreshKey}`;
  const showRemovedByTab = showRemovedByScope[curationScope] ?? {};
  const showRemoved = showRemovedByTab[activeTab] ?? false;

  const isLoadingEvidence =
    !agentsUnavailable &&
    (isHydratingCachedEvidence ||
      isSilentHydrating ||
      (isLoading && !memoryCached && !displayEvidence));
  const agentRetrievalIncomplete =
    shouldRunAgent &&
    !agentsUnavailable &&
    !isLoadingEvidence &&
    !error &&
    !displayEvidence &&
    !isFetching;
  const showRcaAction = !isLoadingEvidence && !error && !agentsUnavailable && displayEvidence;

  const contentColumnStyle = dataRetrievalContentColumnStyle(Boolean(preview));

  return (
    <div
      className="flex h-full min-h-0 w-full flex-col overflow-hidden"
      data-testid="data-retrieval-layout"
    >
      <div className="flex min-h-0 flex-1 overflow-hidden">
        <div
          className="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden"
          data-testid="data-retrieval-main-column"
        >
          <div className="shrink-0 overflow-x-auto">
            <div
              className="mx-auto flex w-full flex-col gap-4 p-6 pb-0"
              style={contentColumnStyle}
            >
              {showRcaAction && (
                <StreamingActionBar
                  text={DATA_RETRIEVAL_INSTRUCTION}
                  className="shrink-0 pb-5"
                >
                  <div className="flex shrink-0 items-center gap-2">
                    <DevAgentConversationButton
                      conversation={agentConversation}
                      title="Data retrieval conversation"
                    />
                    <StartRCAButton />
                  </div>
                </StreamingActionBar>
              )}

              <InvestigationStartingPointBlock
                asset={selectedAsset}
                problemDescription={problemDescription}
                notification={startingPoint?.notification}
              />

              {isLoadingEvidence && (
                <div className="flex items-center gap-3 py-12 text-sm text-muted-foreground">
                  <Loader size={16} />
                  {dataRetrievalLoadingMessage(isHydratingCachedEvidence, isSilentHydrating)}
                </div>
              )}

              {agentsUnavailable && (
                <AgentAvailabilityAlert
                  title="Cannot run data retrieval agent"
                  description="CDF agent access is required before evidence can be gathered for this investigation."
                  issues={agentAvailability?.issues ?? []}
                  queryErrorMessage={
                    isAgentAvailabilityError ? agentAvailabilityQueryError?.message : undefined
                  }
                  onRetry={() => void refetchAgentAvailability()}
                  isRetrying={isCheckingAgents}
                />
              )}

              {!isLoadingEvidence && !agentsUnavailable && error && (
                <div className="flex flex-col gap-3 rounded-lg border border-destructive/30 bg-destructive/10 p-5">
                  <div className="flex items-start gap-3">
                    <IconAlertCircle
                      className="mt-0.5 h-5 w-5 shrink-0 text-destructive"
                      aria-hidden
                    />
                    <div>
                      <p className="text-sm font-medium text-destructive">
                        Evidence retrieval failed
                      </p>
                      <p className="mt-1 text-xs text-muted-foreground">{error.message}</p>
                    </div>
                  </div>
                  <Button
                    variant="secondary"
                    className="self-start"
                    onClick={() => void refetch()}
                    disabled={isFetching}
                  >
                    <IconRefresh className="mr-2 h-4 w-4" aria-hidden />
                    Retry
                  </Button>
                </div>
              )}

              {agentRetrievalIncomplete && (
                <div className="flex flex-col gap-3 rounded-lg border border-destructive/30 bg-destructive/10 p-5">
                  <div className="flex items-start gap-3">
                    <IconAlertCircle
                      className="mt-0.5 h-5 w-5 shrink-0 text-destructive"
                      aria-hidden
                    />
                    <div>
                      <p className="text-sm font-medium text-destructive">
                        Evidence retrieval did not complete
                      </p>
                      <p className="mt-1 text-xs text-muted-foreground">
                        The data retrieval agent did not return evidence. Retry to run the agent
                        again.
                      </p>
                    </div>
                  </div>
                  <Button
                    variant="secondary"
                    className="self-start"
                    onClick={() => void refetch()}
                    disabled={isFetching}
                  >
                    <IconRefresh className="mr-2 h-4 w-4" aria-hidden />
                    Retry
                  </Button>
                </div>
              )}
            </div>
          </div>

          {!isLoadingEvidence && !error && !agentsUnavailable && displayEvidence && curated && (
            <div className="min-h-0 flex-1 overflow-x-auto overflow-hidden px-6 pb-6 pt-4">
              <div
                className="mx-auto flex h-full min-h-0 w-full flex-col"
                style={contentColumnStyle}
              >
                <div className="flex min-h-0 flex-1 flex-col overflow-hidden rounded-lg border border-border">
                  <EvidenceTabBar
                    activeTab={activeTab}
                    onActiveTabChange={setActiveTab}
                    evidence={curated}
                  />
                  <div className="min-h-0 flex-1 overflow-y-auto p-4">
                    <EvidenceWorkbench
                      cacheKey={sessionKey}
                      evidence={displayEvidence}
                      activeTab={activeTab}
                      showRemoved={showRemoved}
                      onShowRemovedChange={(nextShowRemoved) =>
                        setShowRemovedByScope((current) => ({
                          [curationScope]: {
                            ...current[curationScope],
                            [activeTab]: nextShowRemoved,
                          },
                        }))
                      }
                    />
                  </div>
                </div>
              </div>
            </div>
          )}
        </div>
        <EvidencePreviewPanel />
      </div>
    </div>
  );
}

export function DataRetrieval() {
  return (
    <EvidencePreviewProvider>
      <DataRetrievalContent />
    </EvidencePreviewProvider>
  );
}
