import { type Dispatch, type RefObject, useCallback } from "react";

import {
	computeEvidenceAfterAppend,
	computeRemovedEvidenceAfterRemove,
	computeRemovedEvidenceAfterRestore,
	type NavigationAction,
} from "@/contexts/navigationReducer";
import type { EvidenceItemChange } from "@/hooks/useNavigation";
import type {
	InstanceRef,
	ParsedEvidence,
} from "@/services/dataRetrievalTypes";
import {
	type SessionInput,
	startingPointFromSessionMeta,
} from "@/services/investigationNavigation";
import {
	clearEvidenceAndRcaLayers,
	deleteRcaLayer,
	getSession,
	touchSession,
	upsertEvidenceLayer,
	upsertRcaLayer,
} from "@/services/investigationSessionStore";
import {
	exportCauseMapSnapshots,
	getCauseMapSnapshot,
	restoreCauseMapSnapshots,
} from "@/stores/causeMapStore";
import {
	normalizeParsedEvidence,
	type RelatedAssetRef,
} from "@/types/evidence";
import {
	EMPTY_REMOVED_EVIDENCE,
	type EvidenceKind,
	type RemovedEvidence,
} from "@/utils/curateEvidence";
import { evidenceItemKey } from "@/utils/evidenceItemKey";

function logStorePersistenceError(context: string, err: unknown): void {
	console.warn(`[investigationSessionStore] ${context}`, err);
}

interface UseNavigationPersistenceActionsParams {
	activeSessionKey: string | null;
	sessionInput: SessionInput | null;
	investigationEvidenceCacheRef: RefObject<Record<string, ParsedEvidence>>;
	removedFromEvidenceRef: RefObject<Record<string, RemovedEvidence>>;
	dispatch: Dispatch<NavigationAction>;
}

export function useNavigationPersistenceActions({
	activeSessionKey,
	sessionInput,
	investigationEvidenceCacheRef,
	removedFromEvidenceRef,
	dispatch,
}: UseNavigationPersistenceActionsParams) {
	const persistEvidenceLayer = useCallback(
		async (
			sessionKey: string,
			evidence: ParsedEvidence,
			removed: RemovedEvidence
		) => {
			if (!sessionInput || sessionKey !== activeSessionKey) return;
			try {
				await upsertEvidenceLayer(sessionInput, { data: evidence, removed });
			} catch (err) {
				logStorePersistenceError("persist evidence", err);
			}
		},
		[activeSessionKey, sessionInput]
	);

	const persistRemovedState = useCallback(
		async (sessionKey: string, removed: RemovedEvidence) => {
			const evidence = investigationEvidenceCacheRef.current[sessionKey];
			if (!evidence || !sessionInput || sessionKey !== activeSessionKey) return;
			try {
				await upsertEvidenceLayer(sessionInput, { data: evidence, removed });
			} catch (err) {
				logStorePersistenceError("persist removed evidence", err);
			}
		},
		[activeSessionKey, investigationEvidenceCacheRef, sessionInput]
	);

	const setInvestigationEvidence = useCallback(
		(sessionKey: string, evidence: ParsedEvidence) => {
			investigationEvidenceCacheRef.current = {
				...investigationEvidenceCacheRef.current,
				[sessionKey]: evidence,
			};
			dispatch({ type: "setInvestigationEvidence", sessionKey, evidence });
			const removed =
				removedFromEvidenceRef.current[sessionKey] ?? EMPTY_REMOVED_EVIDENCE;
			void persistEvidenceLayer(sessionKey, evidence, removed);
		},
		[
			dispatch,
			investigationEvidenceCacheRef,
			persistEvidenceLayer,
			removedFromEvidenceRef,
		]
	);

	const removeEvidenceItems = useCallback(
		(sessionKey: string, changes: EvidenceItemChange[]) => {
			if (changes.length === 0) return;
			const current =
				removedFromEvidenceRef.current[sessionKey] ?? EMPTY_REMOVED_EVIDENCE;
			const nextRemoved = computeRemovedEvidenceAfterRemove(current, changes);
			if (!nextRemoved) return;
			removedFromEvidenceRef.current = {
				...removedFromEvidenceRef.current,
				[sessionKey]: nextRemoved,
			};
			dispatch({
				type: "setRemovedEvidence",
				sessionKey,
				removed: nextRemoved,
			});
			void persistRemovedState(sessionKey, nextRemoved);
		},
		[dispatch, persistRemovedState, removedFromEvidenceRef]
	);

	const restoreEvidenceItems = useCallback(
		(sessionKey: string, changes: EvidenceItemChange[]) => {
			if (changes.length === 0) return;
			const current = removedFromEvidenceRef.current[sessionKey];
			const nextRemoved = computeRemovedEvidenceAfterRestore(current, changes);
			if (!nextRemoved) return;
			removedFromEvidenceRef.current = {
				...removedFromEvidenceRef.current,
				[sessionKey]: nextRemoved,
			};
			dispatch({
				type: "setRemovedEvidence",
				sessionKey,
				removed: nextRemoved,
			});
			void persistRemovedState(sessionKey, nextRemoved);
		},
		[dispatch, persistRemovedState, removedFromEvidenceRef]
	);

	const appendInvestigationEvidenceItem = useCallback(
		(
			sessionKey: string,
			kind: EvidenceKind,
			item: InstanceRef | RelatedAssetRef
		) => {
			const itemKey = evidenceItemKey(item.space, item.externalId);
			const current = investigationEvidenceCacheRef.current[sessionKey];
			const nextEvidence = computeEvidenceAfterAppend(current, kind, item);
			if (nextEvidence) {
				investigationEvidenceCacheRef.current = {
					...investigationEvidenceCacheRef.current,
					[sessionKey]: nextEvidence,
				};
				dispatch({
					type: "setInvestigationEvidence",
					sessionKey,
					evidence: nextEvidence,
				});
				const removed =
					removedFromEvidenceRef.current[sessionKey] ?? EMPTY_REMOVED_EVIDENCE;
				void persistEvidenceLayer(sessionKey, nextEvidence, removed);
			}
			restoreEvidenceItems(sessionKey, [{ kind, itemKey }]);
		},
		[
			dispatch,
			investigationEvidenceCacheRef,
			persistEvidenceLayer,
			removedFromEvidenceRef,
			restoreEvidenceItems,
		]
	);

	const persistRcaLayer = useCallback(
		async (sessionKey: string, text: string) => {
			if (!sessionInput || sessionKey !== activeSessionKey) return;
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
									evaluations: level.evaluations.map((evaluation) => ({
										...evaluation,
									})),
								}))
							: [];
				await upsertRcaLayer(sessionInput, { text, causeMapLevels });
			} catch (err) {
				logStorePersistenceError("persist RCA", err);
			}
		},
		[activeSessionKey, sessionInput]
	);

	const cacheRCA = useCallback(
		(sessionKey: string, text: string) => {
			dispatch({ type: "cacheRca", sessionKey, text });
			void persistRcaLayer(sessionKey, text);
		},
		[dispatch, persistRcaLayer]
	);

	const fetchStoredSession = useCallback(async () => {
		if (!activeSessionKey) return null;
		try {
			return await getSession(activeSessionKey);
		} catch (err) {
			logStorePersistenceError("read session", err);
			return null;
		}
	}, [activeSessionKey]);

	const loadEvidenceFromStore = useCallback(async (): Promise<boolean> => {
		if (!activeSessionKey) return false;
		try {
			const session = await getSession(activeSessionKey);
			if (!session?.evidence) return false;
			dispatch({
				type: "setStartingPoint",
				startingPoint: startingPointFromSessionMeta(session.meta),
			});
			const { data, removed } = session.evidence;
			const sessionKey = session.key;
			dispatch({
				type: "setInvestigationEvidence",
				sessionKey,
				evidence: normalizeParsedEvidence(data),
			});
			dispatch({
				type: "setRemovedEvidence",
				sessionKey,
				removed: { ...EMPTY_REMOVED_EVIDENCE, ...removed },
			});
			await touchSession(sessionKey);
			return true;
		} catch (err) {
			logStorePersistenceError("load evidence", err);
			return false;
		}
	}, [activeSessionKey, dispatch]);

	const loadRcaFromStore = useCallback(async (): Promise<boolean> => {
		if (!activeSessionKey) return false;
		try {
			const session = await getSession(activeSessionKey);
			const rca = session?.rca;
			if (!rca) return false;
			dispatch({
				type: "cacheRca",
				sessionKey: activeSessionKey,
				text: rca.text,
			});
			restoreCauseMapSnapshots({
				[activeSessionKey]: rca.causeMapLevels ?? [],
			});
			await touchSession(activeSessionKey);
			return true;
		} catch (err) {
			logStorePersistenceError("load RCA", err);
			return false;
		}
	}, [activeSessionKey, dispatch]);

	const clearSessionLayers = useCallback(
		async (sessionKey: string): Promise<void> => {
			dispatch({ type: "clearSessionLayers", sessionKey });
			try {
				await clearEvidenceAndRcaLayers(sessionKey);
			} catch (err) {
				logStorePersistenceError("clear evidence", err);
			}
		},
		[dispatch]
	);

	const clearEvidenceAndRcaLayersFromStore =
		useCallback(async (): Promise<void> => {
			if (!activeSessionKey) return;
			await clearSessionLayers(activeSessionKey);
		}, [activeSessionKey, clearSessionLayers]);

	const clearRcaLayerFromStore = useCallback(async (): Promise<void> => {
		if (!activeSessionKey) return;
		dispatch({ type: "clearRcaLayer", sessionKey: activeSessionKey });
		try {
			await deleteRcaLayer(activeSessionKey);
		} catch (err) {
			logStorePersistenceError("clear RCA", err);
		}
	}, [activeSessionKey, dispatch]);

	return {
		persistEvidenceLayer,
		persistRemovedState,
		persistRcaLayer,
		setInvestigationEvidence,
		removeEvidenceItems,
		restoreEvidenceItems,
		appendInvestigationEvidenceItem,
		cacheRCA,
		fetchStoredSession,
		loadEvidenceFromStore,
		loadRcaFromStore,
		clearSessionLayers,
		clearEvidenceAndRcaLayersFromStore,
		clearRcaLayerFromStore,
	};
}
