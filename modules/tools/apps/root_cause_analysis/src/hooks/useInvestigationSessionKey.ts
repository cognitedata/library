import { createContext, useContext } from "react";

import { useNavigation } from "@/hooks/useNavigation";

const defaultDependencies = {
	useNavigation,
};

export type InvestigationSessionKeyContextType = typeof defaultDependencies;

export const InvestigationSessionKeyContext =
	createContext<InvestigationSessionKeyContextType>(defaultDependencies);

export function useInvestigationSessionKey(): string | null {
	const { useNavigation: useNav } = useContext(InvestigationSessionKeyContext);
	const { activeSessionKey } = useNav();
	return activeSessionKey;
}
