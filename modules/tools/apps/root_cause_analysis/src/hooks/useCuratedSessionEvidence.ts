import { createContext, useContext, useMemo } from "react";

import { useNavigation } from "@/hooks/useNavigation";
import {
	createEmptyParsedEvidence,
	type ParsedEvidence,
	rcaSourceRefAssetsFromEvidence,
	rcaSourceRefInstancesFromEvidence,
} from "@/services/dataRetrievalTypes";
import { getCuratedEvidenceForCache } from "@/utils/curateEvidence";

const defaultDependencies = {
	useNavigation,
};

export type CuratedSessionEvidenceContextType = typeof defaultDependencies;

export const CuratedSessionEvidenceContext =
	createContext<CuratedSessionEvidenceContextType>(defaultDependencies);

export interface UseCuratedSessionEvidenceOptions {
	fallbackEvidence?: ParsedEvidence;
}

export function useCuratedSessionEvidence(
	options: UseCuratedSessionEvidenceOptions = {}
) {
	const { useNavigation: useNav } = useContext(CuratedSessionEvidenceContext);
	const {
		activeSessionKey: sessionKey,
		selectedAsset,
		investigationEvidenceCache,
		removedFromEvidence,
	} = useNav();

	const rawEvidence = sessionKey
		? (investigationEvidenceCache[sessionKey] ?? options.fallbackEvidence)
		: undefined;

	const curatedEvidence = useMemo(() => {
		if (!sessionKey || !rawEvidence) return undefined;
		return getCuratedEvidenceForCache(
			sessionKey,
			rawEvidence,
			removedFromEvidence
		);
	}, [sessionKey, rawEvidence, removedFromEvidence]);

	const sourceRefInstances = useMemo(
		() =>
			curatedEvidence ? rcaSourceRefInstancesFromEvidence(curatedEvidence) : {},
		[curatedEvidence]
	);

	const relatedAssets = useMemo(
		() =>
			rcaSourceRefAssetsFromEvidence(
				curatedEvidence ?? createEmptyParsedEvidence(),
				selectedAsset
			),
		[curatedEvidence, selectedAsset]
	);

	return {
		sessionKey,
		rawEvidence,
		curatedEvidence,
		sourceRefInstances,
		relatedAssets,
	};
}
