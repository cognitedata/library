import { useCogniteSdk } from "@cognite/app-sdk/react";
import {
	createContext,
	useCallback,
	useContext,
	useEffect,
	useState,
} from "react";
import {
	buildNavigationSessionStorageKey,
	clearNavigationSnapshot,
	createNavigationSnapshot,
	loadNavigationSnapshot,
	type NavigationPersistedState,
	type PersistedNavigationSnapshot,
	saveNavigationSnapshot,
} from "@/services/navigationSessionStore";
import appJson from "../../app.json";

const PERSIST_DEBOUNCE_MS = 300;

const defaultDependencies = {
	useCogniteSdk,
	buildNavigationSessionStorageKey,
	clearNavigationSnapshot,
	createNavigationSnapshot,
	loadNavigationSnapshot,
	saveNavigationSnapshot,
};

export type NavigationSessionPersistenceContextType =
	typeof defaultDependencies;

export const NavigationSessionPersistenceContext =
	createContext<NavigationSessionPersistenceContextType>(defaultDependencies);

export interface UseNavigationSessionPersistenceOptions {
	state: NavigationPersistedState;
	applySnapshot?: (snapshot: PersistedNavigationSnapshot) => void;
	onSessionRestored?: () => void;
}

function getInitialRestoreState(
	storageKey: string | null,
	loadSnapshot: typeof loadNavigationSnapshot,
	shouldLoad: boolean
) {
	const snapshot = storageKey && shouldLoad ? loadSnapshot(storageKey) : null;
	return {
		storageKey,
		snapshot,
		appliedStorageKey: storageKey && !snapshot ? storageKey : null,
	};
}

export function useNavigationSessionPersistence({
	state,
	applySnapshot,
	onSessionRestored,
}: UseNavigationSessionPersistenceOptions) {
	const {
		useCogniteSdk: useSdk,
		buildNavigationSessionStorageKey: buildStorageKey,
		clearNavigationSnapshot: clearSnapshot,
		createNavigationSnapshot: createSnapshot,
		loadNavigationSnapshot: loadSnapshot,
		saveNavigationSnapshot: saveSnapshot,
	} = useContext(NavigationSessionPersistenceContext);
	const sdk = useSdk();
	const storageKey = buildStorageKey(
		sdk?.project,
		(appJson as { externalId?: string }).externalId
	);
	const shouldLoad = Boolean(applySnapshot);

	const [restoreState, setRestoreState] = useState(() =>
		getInitialRestoreState(storageKey, loadSnapshot, shouldLoad)
	);

	if (restoreState.storageKey !== storageKey) {
		setRestoreState(
			getInitialRestoreState(storageKey, loadSnapshot, shouldLoad)
		);
	}

	const isRestoreComplete =
		!storageKey || restoreState.appliedStorageKey === storageKey;

	useEffect(() => {
		if (
			!applySnapshot ||
			!storageKey ||
			restoreState.storageKey !== storageKey ||
			!restoreState.snapshot
		) {
			return;
		}
		if (restoreState.appliedStorageKey === storageKey) {
			return;
		}

		applySnapshot(restoreState.snapshot);
		onSessionRestored?.();
		queueMicrotask(() => {
			setRestoreState((prev) =>
				prev.appliedStorageKey === storageKey
					? prev
					: { ...prev, appliedStorageKey: storageKey }
			);
		});
	}, [
		storageKey,
		restoreState.storageKey,
		restoreState.snapshot,
		restoreState.appliedStorageKey,
		applySnapshot,
		onSessionRestored,
	]);

	useEffect(() => {
		if (!storageKey || !isRestoreComplete) return;
		if (
			state.currentPage === "landing" &&
			state.activeFlow === null &&
			state.startingPoint === null
		) {
			return;
		}

		const timer = window.setTimeout(() => {
			saveSnapshot(storageKey, createSnapshot(state));
		}, PERSIST_DEBOUNCE_MS);

		return () => window.clearTimeout(timer);
	}, [storageKey, isRestoreComplete, state, saveSnapshot, createSnapshot]);

	const clearSession = useCallback(() => {
		if (storageKey) {
			clearSnapshot(storageKey);
		}
	}, [storageKey, clearSnapshot]);

	return { clearSession, storageKey };
}
