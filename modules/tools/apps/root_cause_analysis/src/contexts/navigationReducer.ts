import type {
	EvidenceEntryMode,
	EvidenceItemChange,
	RcaEntryMode,
} from "@/hooks/useNavigation";
import type {
	InstanceRef,
	ParsedEvidence,
} from "@/services/dataRetrievalTypes";
import type { PersistedNavigationSnapshot } from "@/services/navigationSessionStore";
import type { RelatedAssetRef } from "@/types/evidence";
import type { Page, WorkflowType } from "@/types/navigation";
import type { StartingPointData } from "@/types/startingPoint";
import type { EvidenceKind, RemovedEvidence } from "@/utils/curateEvidence";
import { evidenceItemKey } from "@/utils/evidenceItemKey";

export const PAGES_AUTO_HYDRATING_FROM_IDB = new Set<Page>([
	"data-retrieval",
	"analysis-rca",
	"report-generation",
]);

export interface NavigationState {
	currentPage: Page;
	activeFlow: WorkflowType;
	startingPoint: StartingPointData | null;
	investigationEvidenceCache: Record<string, ParsedEvidence>;
	removedFromEvidence: Record<string, RemovedEvidence>;
	rcaCache: Record<string, string>;
	evidenceEntryMode: EvidenceEntryMode | null;
	rcaEntryMode: RcaEntryMode | null;
}

export const INITIAL_NAVIGATION_STATE: NavigationState = {
	currentPage: "landing",
	activeFlow: null,
	startingPoint: null,
	investigationEvidenceCache: {},
	removedFromEvidence: {},
	rcaCache: {},
	evidenceEntryMode: null,
	rcaEntryMode: null,
};

export type NavigationAction =
	| { type: "navigate"; page: Page }
	| { type: "setStartingPoint"; startingPoint: StartingPointData | null }
	| {
			type: "setInvestigationEvidence";
			sessionKey: string;
			evidence: ParsedEvidence;
	  }
	| {
			type: "setRemovedEvidence";
			sessionKey: string;
			removed: RemovedEvidence;
	  }
	| { type: "cacheRca"; sessionKey: string; text: string }
	| { type: "clearSessionLayers"; sessionKey: string }
	| { type: "clearRcaLayer"; sessionKey: string }
	| {
			type: "applyPersistedSnapshot";
			snapshot: PersistedNavigationSnapshot;
	  }
	| { type: "beginDataRetrieval"; mode: EvidenceEntryMode }
	| { type: "clearEvidenceEntryMode" }
	| { type: "beginRcaAnalysis"; mode: RcaEntryMode }
	| { type: "clearRcaEntryMode" }
	| { type: "resetFlow" }
	| { type: "startInvestigationFlow"; startingPoint: StartingPointData };

export function shouldAutoHydrateSnapshot(
	snapshot: PersistedNavigationSnapshot
): boolean {
	return (
		snapshot.activeFlow === "investigation" &&
		PAGES_AUTO_HYDRATING_FROM_IDB.has(snapshot.currentPage)
	);
}

export function computeRemovedEvidenceAfterRemove(
	current: RemovedEvidence,
	changes: EvidenceItemChange[]
): RemovedEvidence | null {
	let nextRemoved = current;
	for (const { kind, itemKey } of changes) {
		if (nextRemoved[kind].includes(itemKey)) continue;
		nextRemoved = {
			...nextRemoved,
			[kind]: [...nextRemoved[kind], itemKey],
		};
	}
	return nextRemoved === current ? null : nextRemoved;
}

export function computeRemovedEvidenceAfterRestore(
	current: RemovedEvidence | undefined,
	changes: EvidenceItemChange[]
): RemovedEvidence | null {
	if (!current) return null;
	let nextRemoved = current;
	for (const { kind, itemKey } of changes) {
		if (!nextRemoved[kind].includes(itemKey)) continue;
		nextRemoved = {
			...nextRemoved,
			[kind]: nextRemoved[kind].filter((key) => key !== itemKey),
		};
	}
	return nextRemoved === current ? null : nextRemoved;
}

export function computeEvidenceAfterAppend(
	current: ParsedEvidence | undefined,
	kind: EvidenceKind,
	item: InstanceRef | RelatedAssetRef
): ParsedEvidence | null {
	if (!current) return null;
	const itemKey = evidenceItemKey(item.space, item.externalId);

	if (kind === "assets") {
		const assetItem = item as RelatedAssetRef;
		const exists = current.assets.some(
			(existing) =>
				evidenceItemKey(existing.space, existing.externalId) === itemKey
		);
		if (exists) return null;
		return {
			...current,
			assets: [...current.assets, assetItem],
		};
	}

	const list = current[kind];
	const exists = list.some(
		(existing) =>
			evidenceItemKey(existing.space, existing.externalId) === itemKey
	);
	if (exists) return null;

	return {
		...current,
		[kind]: [...list, item as InstanceRef],
	};
}

function omitKey<T>(record: Record<string, T>, key: string): Record<string, T> {
	const next = { ...record };
	delete next[key];
	return next;
}

export function navigationReducer(
	state: NavigationState,
	action: NavigationAction
): NavigationState {
	switch (action.type) {
		case "navigate":
			return { ...state, currentPage: action.page };
		case "setStartingPoint":
			return { ...state, startingPoint: action.startingPoint };
		case "setInvestigationEvidence":
			return {
				...state,
				investigationEvidenceCache: {
					...state.investigationEvidenceCache,
					[action.sessionKey]: action.evidence,
				},
			};
		case "setRemovedEvidence":
			return {
				...state,
				removedFromEvidence: {
					...state.removedFromEvidence,
					[action.sessionKey]: action.removed,
				},
			};
		case "cacheRca":
			return {
				...state,
				rcaCache: {
					...state.rcaCache,
					[action.sessionKey]: action.text,
				},
			};
		case "clearSessionLayers":
			return {
				...state,
				investigationEvidenceCache: omitKey(
					state.investigationEvidenceCache,
					action.sessionKey
				),
				removedFromEvidence: omitKey(
					state.removedFromEvidence,
					action.sessionKey
				),
				rcaCache: omitKey(state.rcaCache, action.sessionKey),
			};
		case "clearRcaLayer":
			return {
				...state,
				rcaCache: omitKey(state.rcaCache, action.sessionKey),
			};
		case "applyPersistedSnapshot": {
			const restoredPage =
				action.snapshot.currentPage === "landing"
					? "incident"
					: action.snapshot.currentPage;
			return {
				...state,
				currentPage: restoredPage,
				activeFlow: action.snapshot.activeFlow,
				startingPoint: action.snapshot.startingPoint,
				evidenceEntryMode: null,
				rcaEntryMode: null,
			};
		}
		case "beginDataRetrieval":
			return {
				...state,
				evidenceEntryMode: action.mode,
				currentPage: "data-retrieval",
			};
		case "clearEvidenceEntryMode":
			return { ...state, evidenceEntryMode: null };
		case "beginRcaAnalysis":
			return {
				...state,
				rcaEntryMode: action.mode,
				currentPage: "analysis-rca",
			};
		case "clearRcaEntryMode":
			return { ...state, rcaEntryMode: null };
		case "resetFlow":
			return INITIAL_NAVIGATION_STATE;
		case "startInvestigationFlow":
			return {
				...state,
				startingPoint: action.startingPoint,
				activeFlow: "investigation",
				evidenceEntryMode: null,
				rcaEntryMode: null,
				currentPage: "equipment-overview",
			};
	}
}
