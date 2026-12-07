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
	toggleAllFlatItems: (
		kind: EvidenceKind,
		allItems: InstanceRef[] | RelatedAssetRef[],
		include: boolean
	) => void;
	removeFlatItem: (kind: EvidenceKind, itemKey: string) => void;
	restoreFlatItem: (kind: EvidenceKind, itemKey: string) => void;
	toggleFileCategory: (categoryFiles: InstanceRef[], include: boolean) => void;
	removeFileItem: (itemKey: string) => void;
	restoreFileItem: (itemKey: string) => void;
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

	const closeFilePreviewIfRemoved = useCallback(
		(fileKeys: string[]) => {
			if (
				preview?.kind === "file" &&
				fileKeys.includes(
					evidenceItemKey(preview.ref.space, preview.ref.externalId)
				)
			) {
				closePreview();
			}
		},
		[preview, closePreview]
	);

	const toggleAllFlatItems = useCallback(
		(
			kind: EvidenceKind,
			allItems: InstanceRef[] | RelatedAssetRef[],
			include: boolean
		) => {
			const changes = allItems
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
			if (
				preview &&
				evidenceTabForPreviewTarget(preview) === kind &&
				changes.some(
					(change) =>
						change.itemKey ===
						evidenceItemKey(preview.ref.space, preview.ref.externalId)
				)
			) {
				closePreview();
			}
		},
		[
			cacheKey,
			isEvidenceRemoved,
			restoreEvidenceItems,
			removeEvidenceItems,
			preview,
			closePreview,
		]
	);

	const removeFlatItem = useCallback(
		(kind: EvidenceKind, itemKey: string) => {
			removeEvidenceItems(cacheKey, [{ kind, itemKey }]);
		},
		[cacheKey, removeEvidenceItems]
	);

	const restoreFlatItem = useCallback(
		(kind: EvidenceKind, itemKey: string) => {
			restoreEvidenceItems(cacheKey, [{ kind, itemKey }]);
		},
		[cacheKey, restoreEvidenceItems]
	);

	const toggleFileCategory = useCallback(
		(categoryFiles: InstanceRef[], include: boolean) => {
			const changes = categoryFiles
				.filter((file) =>
					include
						? isEvidenceRemoved(
								cacheKey,
								"files",
								evidenceItemKey(file.space, file.externalId)
							)
						: !isEvidenceRemoved(
								cacheKey,
								"files",
								evidenceItemKey(file.space, file.externalId)
							)
				)
				.map((file) => ({
					kind: "files" as const,
					itemKey: evidenceItemKey(file.space, file.externalId),
				}));

			if (include) {
				restoreEvidenceItems(cacheKey, changes);
				return;
			}

			removeEvidenceItems(cacheKey, changes);
			closeFilePreviewIfRemoved(changes.map((change) => change.itemKey));
		},
		[
			cacheKey,
			isEvidenceRemoved,
			restoreEvidenceItems,
			removeEvidenceItems,
			closeFilePreviewIfRemoved,
		]
	);

	const removeFileItem = useCallback(
		(itemKey: string) => {
			removeEvidenceItems(cacheKey, [{ kind: "files", itemKey }]);
			closeFilePreviewIfRemoved([itemKey]);
		},
		[cacheKey, removeEvidenceItems, closeFilePreviewIfRemoved]
	);

	const restoreFileItem = useCallback(
		(itemKey: string) => {
			restoreEvidenceItems(cacheKey, [{ kind: "files", itemKey }]);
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
		toggleAllFlatItems,
		removeFlatItem,
		restoreFlatItem,
		toggleFileCategory,
		removeFileItem,
		restoreFileItem,
	};
}
