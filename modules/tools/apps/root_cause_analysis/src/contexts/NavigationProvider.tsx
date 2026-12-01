import {
  type ReactNode,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
} from 'react';

import {
  NavigationContext,
  type NavigationContextType,
  type EvidenceEntryMode,
  type EvidenceItemChange,
  type StartInvestigationFlowOptions,
  type RcaEntryMode,
} from '@/hooks/useNavigation';
import { useNavigationSessionPersistence } from '@/hooks/useNavigationSessionPersistence';
import type { ParsedEvidence, InstanceRef } from '@/services/dataRetrievalTypes';
import {
  buildSessionInput,
  resolveActiveSessionKey,
  startingPointFromSessionMeta,
} from '@/services/investigationNavigation';
import {
  clearEvidenceAndRcaLayers,
  deleteRcaLayer,
  getSession,
  touchSession,
  upsertEvidenceLayer,
  upsertRcaLayer,
} from '@/services/investigationSessionStore';
import type { PersistedNavigationSnapshot } from '@/services/navigationSessionStore';
import {
  exportCauseMapSnapshots,
  getCauseMapSnapshot,
  restoreCauseMapSnapshots,
} from '@/stores/causeMapStore';
import { normalizeParsedEvidence, type RelatedAssetRef } from '@/types/evidence';
import type { Page, WorkflowType } from '@/types/navigation';
import type { StartingPointData } from '@/types/startingPoint';
import {
  EMPTY_REMOVED_EVIDENCE,
  type EvidenceKind,
  type RemovedEvidence,
} from '@/utils/curateEvidence';
import { evidenceItemKey } from '@/utils/evidenceItemKey';

const PAGES_AUTO_HYDRATING_FROM_IDB = new Set<Page>([
  'data-retrieval',
  'analysis-rca',
  'report-generation',
]);

function logStorePersistenceError(context: string, err: unknown): void {
  console.warn(`[investigationSessionStore] ${context}`, err);
}

export function NavigationProvider({ children }: { children: ReactNode }) {
  const [currentPage, setCurrentPage] = useState<Page>('landing');
  const [activeFlow, setActiveFlow] = useState<WorkflowType>(null);
  const [startingPoint, setStartingPoint] = useState<StartingPointData | null>(null);
  const [investigationEvidenceCache, setInvestigationEvidenceCache] = useState<
    Record<string, ParsedEvidence>
  >({});
  const [removedFromEvidence, setRemovedFromEvidence] = useState<
    Record<string, RemovedEvidence>
  >({});
  const [rcaCache, setRcaCache] = useState<Record<string, string>>({});
  const [evidenceEntryMode, setEvidenceEntryMode] = useState<EvidenceEntryMode | null>(null);
  const [rcaEntryMode, setRcaEntryMode] = useState<RcaEntryMode | null>(null);

  const selectedAsset = startingPoint?.asset ?? null;
  const problemDescription = startingPoint?.problemDescription ?? '';

  const sessionInput = useMemo(() => buildSessionInput(startingPoint), [startingPoint]);

  const activeSessionKey = useMemo(
    () => resolveActiveSessionKey(startingPoint),
    [startingPoint],
  );

  const removedFromEvidenceRef = useRef(removedFromEvidence);
  const investigationEvidenceCacheRef = useRef(investigationEvidenceCache);

  useEffect(() => {
    removedFromEvidenceRef.current = removedFromEvidence;
    investigationEvidenceCacheRef.current = investigationEvidenceCache;
  }, [removedFromEvidence, investigationEvidenceCache]);

  const navigate = useCallback((page: Page) => {
    setCurrentPage(page);
  }, []);

  const persistEvidenceLayer = useCallback(
    async (sessionKey: string, evidence: ParsedEvidence, removed: RemovedEvidence) => {
      if (!sessionInput || sessionKey !== activeSessionKey) return;
      try {
        await upsertEvidenceLayer(sessionInput, { data: evidence, removed });
      } catch (err) {
        logStorePersistenceError('persist evidence', err);
      }
    },
    [activeSessionKey, sessionInput],
  );

  const setInvestigationEvidence = useCallback(
    (sessionKey: string, evidence: ParsedEvidence) => {
      setInvestigationEvidenceCache((prev) => {
        const next = { ...prev, [sessionKey]: evidence };
        const removed = removedFromEvidenceRef.current[sessionKey] ?? EMPTY_REMOVED_EVIDENCE;
        void persistEvidenceLayer(sessionKey, evidence, removed);
        return next;
      });
    },
    [persistEvidenceLayer],
  );

  const persistRemovedState = useCallback(
    async (sessionKey: string, removed: RemovedEvidence) => {
      const evidence = investigationEvidenceCacheRef.current[sessionKey];
      if (!evidence || !sessionInput || sessionKey !== activeSessionKey) {
        return;
      }
      try {
        await upsertEvidenceLayer(sessionInput, { data: evidence, removed });
      } catch (err) {
        logStorePersistenceError('persist removed evidence', err);
      }
    },
    [activeSessionKey, sessionInput],
  );

  const removeEvidenceItems = useCallback(
    (sessionKey: string, changes: EvidenceItemChange[]) => {
      if (changes.length === 0) return;

      setRemovedFromEvidence((prev) => {
        const current = prev[sessionKey] ?? EMPTY_REMOVED_EVIDENCE;
        let nextRemoved = current;

        for (const { kind, itemKey } of changes) {
          if (nextRemoved[kind].includes(itemKey)) continue;
          nextRemoved = {
            ...nextRemoved,
            [kind]: [...nextRemoved[kind], itemKey],
          };
        }

        if (nextRemoved === current) return prev;
        void persistRemovedState(sessionKey, nextRemoved);
        return { ...prev, [sessionKey]: nextRemoved };
      });
    },
    [persistRemovedState],
  );

  const restoreEvidenceItems = useCallback(
    (sessionKey: string, changes: EvidenceItemChange[]) => {
      if (changes.length === 0) return;

      setRemovedFromEvidence((prev) => {
        const current = prev[sessionKey];
        if (!current) return prev;

        let nextRemoved = current;
        for (const { kind, itemKey } of changes) {
          if (!nextRemoved[kind].includes(itemKey)) continue;
          nextRemoved = {
            ...nextRemoved,
            [kind]: nextRemoved[kind].filter((key) => key !== itemKey),
          };
        }

        if (nextRemoved === current) return prev;
        void persistRemovedState(sessionKey, nextRemoved);
        return { ...prev, [sessionKey]: nextRemoved };
      });
    },
    [persistRemovedState],
  );

  const appendInvestigationEvidenceItem = useCallback(
    (sessionKey: string, kind: EvidenceKind, item: InstanceRef | RelatedAssetRef) => {
      const itemKey = evidenceItemKey(item.space, item.externalId);

      setInvestigationEvidenceCache((prev) => {
        const current = prev[sessionKey];
        if (!current) return prev;

        if (kind === 'assets') {
          const assetItem = item as RelatedAssetRef;
          const exists = current.assets.some(
            (existing) =>
              evidenceItemKey(existing.space, existing.externalId) === itemKey,
          );
          if (exists) return prev;

          const nextEvidence: ParsedEvidence = {
            ...current,
            assets: [...current.assets, assetItem],
          };
          const removed = removedFromEvidenceRef.current[sessionKey] ?? EMPTY_REMOVED_EVIDENCE;
          void persistEvidenceLayer(sessionKey, nextEvidence, removed);
          return { ...prev, [sessionKey]: nextEvidence };
        }

        const list = current[kind];
        const exists = list.some(
          (existing) => evidenceItemKey(existing.space, existing.externalId) === itemKey,
        );
        if (exists) return prev;

        const nextEvidence: ParsedEvidence = {
          ...current,
          [kind]: [...list, item as InstanceRef],
        };
        const removed = removedFromEvidenceRef.current[sessionKey] ?? EMPTY_REMOVED_EVIDENCE;
        void persistEvidenceLayer(sessionKey, nextEvidence, removed);
        return { ...prev, [sessionKey]: nextEvidence };
      });

      restoreEvidenceItems(sessionKey, [{ kind, itemKey }]);
    },
    [persistEvidenceLayer, restoreEvidenceItems],
  );

  const isEvidenceRemoved = useCallback(
    (sessionKey: string, kind: EvidenceKind, itemKey: string) => {
      return removedFromEvidence[sessionKey]?.[kind].includes(itemKey) ?? false;
    },
    [removedFromEvidence],
  );

  const cacheRCA = useCallback(
    (sessionKey: string, text: string) => {
      setRcaCache((prev) => ({
        ...prev,
        [sessionKey]: text,
      }));
      if (!sessionInput || sessionKey !== activeSessionKey) return;
      void (async () => {
        try {
          const snapshots = exportCauseMapSnapshots();
          const committedLevels = snapshots[sessionKey];
          const liveLevels = getCauseMapSnapshot().levels;
          const causeMapLevels =
            committedLevels && committedLevels.length > 0
              ? committedLevels
              : liveLevels.length > 0
                ? liveLevels.map((level) => ({
                    ...level,
                    evaluations: level.evaluations.map((evaluation) => ({ ...evaluation })),
                  }))
                : [];
          await upsertRcaLayer(sessionInput, {
            text,
            causeMapLevels,
          });
        } catch (err) {
          logStorePersistenceError('persist RCA', err);
        }
      })();
    },
    [activeSessionKey, sessionInput],
  );

  const fetchStoredSession = useCallback(async () => {
    if (!activeSessionKey) return null;
    try {
      return await getSession(activeSessionKey);
    } catch (err) {
      logStorePersistenceError('read session', err);
      return null;
    }
  }, [activeSessionKey]);

  const loadEvidenceFromStore = useCallback(async (): Promise<boolean> => {
    if (!activeSessionKey) return false;
    try {
      const session = await getSession(activeSessionKey);
      if (!session?.evidence) return false;

      setStartingPoint(startingPointFromSessionMeta(session.meta));

      const { data, removed } = session.evidence;
      const sessionKey = session.key;
      const normalizedData = normalizeParsedEvidence(data);
      const normalizedRemoved = {
        ...EMPTY_REMOVED_EVIDENCE,
        ...removed,
      };
      setInvestigationEvidenceCache((prev) => ({
        ...prev,
        [sessionKey]: normalizedData,
      }));
      setRemovedFromEvidence((prev) => ({
        ...prev,
        [sessionKey]: normalizedRemoved,
      }));
      await touchSession(sessionKey);
      return true;
    } catch (err) {
      logStorePersistenceError('load evidence', err);
      return false;
    }
  }, [activeSessionKey]);

  const loadRcaFromStore = useCallback(async (): Promise<boolean> => {
    if (!activeSessionKey) return false;
    try {
      const session = await getSession(activeSessionKey);
      const rca = session?.rca;
      if (!rca) return false;
      setRcaCache((prev) => ({
        ...prev,
        [activeSessionKey]: rca.text,
      }));
      restoreCauseMapSnapshots({
        [activeSessionKey]: rca.causeMapLevels ?? [],
      });
      await touchSession(activeSessionKey);
      return true;
    } catch (err) {
      logStorePersistenceError('load RCA', err);
      return false;
    }
  }, [activeSessionKey]);

  const clearSessionLayers = useCallback(async (sessionKey: string): Promise<void> => {
    setInvestigationEvidenceCache((prev) => {
      const next = { ...prev };
      delete next[sessionKey];
      return next;
    });
    setRemovedFromEvidence((prev) => {
      const next = { ...prev };
      delete next[sessionKey];
      return next;
    });
    setRcaCache((prev) => {
      const next = { ...prev };
      delete next[sessionKey];
      return next;
    });
    try {
      await clearEvidenceAndRcaLayers(sessionKey);
    } catch (err) {
      logStorePersistenceError('clear evidence', err);
    }
  }, []);

  const clearEvidenceAndRcaLayersFromStore = useCallback(async (): Promise<void> => {
    if (!activeSessionKey) return;
    await clearSessionLayers(activeSessionKey);
  }, [activeSessionKey, clearSessionLayers]);

  const clearRcaLayerFromStore = useCallback(async (): Promise<void> => {
    if (!activeSessionKey) return;
    setRcaCache((prev) => {
      const next = { ...prev };
      delete next[activeSessionKey];
      return next;
    });
    try {
      await deleteRcaLayer(activeSessionKey);
    } catch (err) {
      logStorePersistenceError('clear RCA', err);
    }
  }, [activeSessionKey]);

  const shouldAutoHydrateFromRestoreRef = useRef(false);

  const applyPersistedNavigationSnapshot = useCallback(
    (snapshot: PersistedNavigationSnapshot) => {
      const restoredPage =
        snapshot.currentPage === 'landing' ? 'incident' : snapshot.currentPage;
      setCurrentPage(restoredPage);
      setActiveFlow(snapshot.activeFlow);
      setStartingPoint(snapshot.startingPoint);
      setEvidenceEntryMode(null);
      setRcaEntryMode(null);
      shouldAutoHydrateFromRestoreRef.current =
        snapshot.activeFlow === 'investigation' &&
        PAGES_AUTO_HYDRATING_FROM_IDB.has(snapshot.currentPage);
    },
    [],
  );

  const persistedNavigationState = useMemo(
    () => ({
      currentPage,
      activeFlow,
      startingPoint,
    }),
    [currentPage, activeFlow, startingPoint],
  );

  const { clearSession: clearNavigationSession } = useNavigationSessionPersistence({
    state: persistedNavigationState,
    applySnapshot: applyPersistedNavigationSnapshot,
  });

  useEffect(() => {
    if (!shouldAutoHydrateFromRestoreRef.current) return;
    if (activeFlow !== 'investigation' || !activeSessionKey) {
      shouldAutoHydrateFromRestoreRef.current = false;
      return;
    }
    if (!PAGES_AUTO_HYDRATING_FROM_IDB.has(currentPage)) {
      shouldAutoHydrateFromRestoreRef.current = false;
      return;
    }

    shouldAutoHydrateFromRestoreRef.current = false;
    const page = currentPage;
    void (async () => {
      await loadEvidenceFromStore();
      if (page === 'analysis-rca' || page === 'report-generation') {
        await loadRcaFromStore();
      }
    })();
  }, [
    activeFlow,
    activeSessionKey,
    currentPage,
    loadEvidenceFromStore,
    loadRcaFromStore,
  ]);

  const beginDataRetrieval = useCallback((mode: EvidenceEntryMode) => {
    setEvidenceEntryMode(mode);
    setCurrentPage('data-retrieval');
  }, []);

  const clearEvidenceEntryMode = useCallback(() => {
    setEvidenceEntryMode(null);
  }, []);

  const beginRcaAnalysis = useCallback((mode: RcaEntryMode) => {
    setRcaEntryMode(mode);
    setCurrentPage('analysis-rca');
  }, []);

  const clearRcaEntryMode = useCallback(() => {
    setRcaEntryMode(null);
  }, []);

  const resetFlow = useCallback(() => {
    clearNavigationSession();
    setCurrentPage('landing');
    setActiveFlow(null);
    setStartingPoint(null);
    setInvestigationEvidenceCache({});
    setRemovedFromEvidence({});
    setRcaCache({});
    setEvidenceEntryMode(null);
    setRcaEntryMode(null);
  }, [clearNavigationSession]);

  const updateStartingPoint = useCallback(
    async (next: StartingPointData) => {
      const nextSessionKey = resolveActiveSessionKey(next);
      if (activeSessionKey && activeSessionKey !== nextSessionKey) {
        await clearSessionLayers(activeSessionKey);
      }
      setStartingPoint(next);
    },
    [activeSessionKey, clearSessionLayers],
  );

  const startInvestigationFlow = useCallback(({ startingPoint: next }: StartInvestigationFlowOptions) => {
    setStartingPoint(next);
    setActiveFlow('investigation');
    setEvidenceEntryMode(null);
    setRcaEntryMode(null);
    setCurrentPage('equipment-overview');
  }, []);

  const value = useMemo<NavigationContextType>(
    () => ({
      currentPage,
      navigate,
      activeFlow,
      startingPoint,
      problemDescription,
      selectedAsset,
      activeSessionKey,
      sessionInput,
      investigationEvidenceCache,
      removedFromEvidence,
      rcaCache,
      evidenceEntryMode,
      rcaEntryMode,
      startInvestigationFlow,
      setInvestigationEvidence,
      appendInvestigationEvidenceItem,
      removeEvidenceItems,
      restoreEvidenceItems,
      isEvidenceRemoved,
      cacheRCA,
      resetFlow,
      updateStartingPoint,
      fetchStoredSession,
      loadEvidenceFromStore,
      loadRcaFromStore,
      clearEvidenceAndRcaLayers: clearEvidenceAndRcaLayersFromStore,
      clearRcaLayerFromStore,
      beginDataRetrieval,
      clearEvidenceEntryMode,
      beginRcaAnalysis,
      clearRcaEntryMode,
    }),
    [
      currentPage,
      navigate,
      activeFlow,
      startingPoint,
      problemDescription,
      selectedAsset,
      activeSessionKey,
      sessionInput,
      investigationEvidenceCache,
      removedFromEvidence,
      rcaCache,
      evidenceEntryMode,
      rcaEntryMode,
      startInvestigationFlow,
      setInvestigationEvidence,
      appendInvestigationEvidenceItem,
      removeEvidenceItems,
      restoreEvidenceItems,
      isEvidenceRemoved,
      cacheRCA,
      resetFlow,
      updateStartingPoint,
      fetchStoredSession,
      loadEvidenceFromStore,
      loadRcaFromStore,
      clearEvidenceAndRcaLayersFromStore,
      clearRcaLayerFromStore,
      beginDataRetrieval,
      clearEvidenceEntryMode,
      beginRcaAnalysis,
      clearRcaEntryMode,
    ],
  );

  return (
    <NavigationContext.Provider value={value}>{children}</NavigationContext.Provider>
  );
}
