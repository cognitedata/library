import { createContext, useContext, useSyncExternalStore } from "react";

import {
	type CauseMapState,
	getCauseMapSnapshot,
	subscribeCauseMap,
} from "@/stores/causeMapStore";

const defaultDependencies = {
	subscribeCauseMap,
	getCauseMapSnapshot,
};

export type CauseMapStoreContextType = typeof defaultDependencies;

export const CauseMapStoreContext =
	createContext<CauseMapStoreContextType>(defaultDependencies);

export function useCauseMapStore(): CauseMapState {
	const { subscribeCauseMap: subscribe, getCauseMapSnapshot: getSnapshot } =
		useContext(CauseMapStoreContext);
	return useSyncExternalStore(subscribe, getSnapshot);
}
