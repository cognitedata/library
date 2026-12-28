import { createContext, useContext } from "react";

import type { NavigationState } from "@/contexts/navigationReducer";
import type { useNavigationPersistenceActions } from "@/contexts/useNavigationPersistenceActions";
import type { useNavigationActions } from "@/hooks/useNavigationActions";
import type { SessionInput } from "@/services/investigationNavigation";
import type { AssetSummary } from "@/types/asset";
import type { StartingPointData } from "@/types/startingPoint";
import type { EvidenceKind } from "@/utils/curateEvidence";

export interface StartInvestigationFlowOptions {
	startingPoint: StartingPointData;
}

type InvestigationEntryMode = "run-fresh" | "use-cached";

export type EvidenceEntryMode = InvestigationEntryMode;

export type RcaEntryMode = InvestigationEntryMode;

export interface EvidenceItemChange {
	kind: EvidenceKind;
	itemKey: string;
}

export type NavigationContextType = NavigationState & {
	problemDescription: string;
	selectedAsset: AssetSummary | null;
	activeSessionKey: string | null;
	sessionInput: SessionInput | null;
} & Omit<
		ReturnType<typeof useNavigationPersistenceActions>,
		"clearSessionLayers"
	> &
	ReturnType<typeof useNavigationActions>;

export const NavigationContext = createContext<NavigationContextType | null>(
	null
);

export function useNavigation(): NavigationContextType {
	const context = useContext(NavigationContext);
	if (!context) {
		throw new Error("useNavigation must be used within NavigationProvider");
	}
	return context;
}
