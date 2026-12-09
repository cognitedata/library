import {
	createContext,
	useCallback,
	useContext,
	useMemo,
	useState,
} from "react";

import {
	type EvidencePreviewTarget,
	type EvidenceTab,
	evidenceTabForPreviewTarget,
	useEvidencePreview,
} from "@/hooks/useEvidencePreview";
import { useNavigation } from "@/hooks/useNavigation";
import type {
	InstanceRef,
	ParsedEvidence,
} from "@/services/dataRetrievalTypes";
import {
	buildFileCategoryDisplayRows,
	type FileCategoryDisplayRow,
} from "@/services/rcaCanvasFileCategoryLayout";
import type { RelatedAssetRef } from "@/types/evidence";
import {
	curateEvidence,
	EMPTY_REMOVED_EVIDENCE,
	type EvidenceKind,
} from "@/utils/curateEvidence";
import { evidenceItemKey } from "@/utils/evidenceItemKey";

const defaultDependencies = {
	useNavigation,
	useEvidencePreview,
};

export type EvidenceWorkbenchViewModelContextType = typeof defaultDependencies;

export const EvidenceWorkbenchViewModelContext =
	createContext<EvidenceWorkbenchViewModelContextType>(defaultDependencies);

export interface UseEvidenceWorkbenchViewModelParams {
	cacheKey: string;
	evidence: ParsedEvidence;
	activeTab: EvidenceTab;
	showRemoved: boolean;
}

export interface EvidenceWorkbenchViewModel {
	displayEvidence: ParsedEvidence;
	activeTabRemovedCount: number;
	fileCategoryRows: FileCategoryDisplayRow<InstanceRef>[];
	visibleFileKeys: Set<string>;
	visibleOpenFileSections: string[];
	setOpenFileSections: (sections: string[]) => void;
	isEvidenceRemoved: (
		cacheKey: string,
		kind: EvidenceKind,
		itemKey: string
	) => boolean;
	isPreviewOpen: (target: EvidencePreviewTarget) => boolean;
	togglePreview: (target: EvidencePreviewTarget) => void;
	toggleItems: (
		kind: EvidenceKind,
		items: Array<InstanceRef | RelatedAssetRef>,
		include: boolean
	) => void;
	removeItem: (kind: EvidenceKind, itemKey: string) => void;
	restoreItem: (kind: EvidenceKind, itemKey: string) => void;
}

export function useEvidenceWorkbenchViewModel({
	cacheKey,
	evidence,
	activeTab,
	showRemoved,
}: UseEvidenceWorkbenchViewModelParams): EvidenceWorkbenchViewModel {
	const { useNavigation: useNav, useEvidencePreview: usePreview } = useContext(
		EvidenceWorkbenchViewModelContext
	);
	const {
		removedFromEvidence,
		isEvidenceRemoved,
		removeEvidenceItems,
		restoreEvidenceItems,
	} = useNav();
	const { preview, togglePreview, isPreviewOpen, closePreview } = usePreview();

	const removed = removedFromEvidence[cacheKey] ?? EMPTY_REMOVED_EVIDENCE;
	const curated = useMemo(
		() => curateEvidence(evidence, removed),
		[evidence, removed]
	);
	const displayEvidence = showRemoved ? evidence : curated;
	const activeTabRemovedCount = removed[activeTab]?.length ?? 0;

	const fileCategoryRows = useMemo(
		() => buildFileCategoryDisplayRows(evidence.files),
		[evidence.files]
	);
	const visibleFileKeys = useMemo(
		() =>
			new Set(
				displayEvidence.files.map((file) =>
					evidenceItemKey(file.space, file.externalId)
				)
			),
		[displayEvidence.files]
	);
	const [openFileSections, setOpenFileSections] = useState<string[]>(() =>
		fileCategoryRows.map((row) => row.key)
	);
	const visibleOpenFileSections = useMemo(
		() =>
			openFileSections.filter((key) =>
				fileCategoryRows.some((row) => row.key === key)
			),
		[openFileSections, fileCategoryRows]
	);

	const closePreviewIfRemoved = useCallback(
		(kind: EvidenceKind, itemKeys: string[]) => {
			if (!preview) return;
			const matchesKind =
				(kind === "files" && preview.kind === "file") ||
				evidenceTabForPreviewTarget(preview) === kind;
			if (
				matchesKind &&
				itemKeys.includes(
					evidenceItemKey(preview.ref.space, preview.ref.externalId)
				)
			) {
				closePreview();
			}
		},
		[preview, closePreview]
	);

	const toggleItems = useCallback(
		(
			kind: EvidenceKind,
			items: Array<InstanceRef | RelatedAssetRef>,
			include: boolean
		) => {
			const changes = items
				.filter((item) =>
					include
						? isEvidenceRemoved(
								cacheKey,
								kind,
								evidenceItemKey(item.space, item.externalId)
							)
						: !isEvidenceRemoved(
								cacheKey,
								kind,
								evidenceItemKey(item.space, item.externalId)
							)
				)
				.map((item) => ({
					kind,
					itemKey: evidenceItemKey(item.space, item.externalId),
				}));

			if (include) {
				restoreEvidenceItems(cacheKey, changes);
				return;
			}

			removeEvidenceItems(cacheKey, changes);
			closePreviewIfRemoved(
				kind,
				changes.map((change) => change.itemKey)
			);
		},
		[
			cacheKey,
			isEvidenceRemoved,
			restoreEvidenceItems,
			removeEvidenceItems,
			closePreviewIfRemoved,
		]
	);

	const removeItem = useCallback(
		(kind: EvidenceKind, itemKey: string) => {
			removeEvidenceItems(cacheKey, [{ kind, itemKey }]);
			if (kind === "files") {
				closePreviewIfRemoved(kind, [itemKey]);
			}
		},
		[cacheKey, removeEvidenceItems, closePreviewIfRemoved]
	);

	const restoreItem = useCallback(
		(kind: EvidenceKind, itemKey: string) => {
			restoreEvidenceItems(cacheKey, [{ kind, itemKey }]);
		},
		[cacheKey, restoreEvidenceItems]
	);

	return {
		displayEvidence,
		activeTabRemovedCount,
		fileCategoryRows,
		visibleFileKeys,
		visibleOpenFileSections,
		setOpenFileSections,
		isEvidenceRemoved,
		isPreviewOpen,
		togglePreview,
		toggleItems,
		removeItem,
		restoreItem,
	};
}
