/**
 * Cause Map Store
 *
 * Module-level event store for ISO 14224 cause map navigation state.
 * The navigate_cause_map tool handler pushes evaluation levels here,
 * and RCA UI (e.g. CauseMapThinkingPanel) subscribes via useSyncExternalStore.
 */

interface CauseMapEvaluation {
	key: string;
	label: string;
	failureRate?: number;
	relevant: boolean;
	reason: string;
}

export interface CauseMapLevel {
	name: string;
	evaluations: CauseMapEvaluation[];
	selectedKey: string;
}

export interface CauseMapState {
	levels: CauseMapLevel[];
	/** Bumps when a snapshot is saved — triggers re-subscribe for inspection link. */
	snapshotVersion: number;
}

function cloneLevels(levels: CauseMapLevel[]): CauseMapLevel[] {
	return levels.map((l) => ({
		name: l.name,
		selectedKey: l.selectedKey,
		evaluations: l.evaluations.map((e) => ({ ...e })),
	}));
}

const snapshotsByCacheKey = new Map<string, CauseMapLevel[]>();

let state: CauseMapState = { levels: [], snapshotVersion: 0 };

type Listener = () => void;
const listeners = new Set<Listener>();

function emit() {
	for (const fn of listeners) fn();
}

export function getCauseMapSnapshot(): CauseMapState {
	return state;
}

export function subscribeCauseMap(onStoreChange: Listener): () => void {
	listeners.add(onStoreChange);
	return () => listeners.delete(onStoreChange);
}

export function resetCauseMap(): void {
	state = { ...state, levels: [] };
	emit();
}

/** Persist tree for this RCA session key (notification or asset id). */
export function commitCauseMapSnapshot(cacheKey: string): void {
	if (state.levels.length === 0) {
		if (!snapshotsByCacheKey.delete(cacheKey)) return;
		state = {
			...state,
			snapshotVersion: state.snapshotVersion + 1,
		};
		emit();
		return;
	}
	snapshotsByCacheKey.set(cacheKey, cloneLevels(state.levels));
	state = {
		...state,
		snapshotVersion: state.snapshotVersion + 1,
	};
	emit();
}

export function getCauseMapInspectionSnapshot(
	cacheKey: string | undefined
): CauseMapLevel[] | null {
	if (!cacheKey) return null;
	const s = snapshotsByCacheKey.get(cacheKey);
	return s && s.length > 0 ? s : null;
}

export function exportCauseMapSnapshots(): Record<string, CauseMapLevel[]> {
	const out: Record<string, CauseMapLevel[]> = {};
	for (const [key, levels] of snapshotsByCacheKey) {
		out[key] = cloneLevels(levels);
	}
	return out;
}

export function restoreCauseMapSnapshots(
	snapshots: Record<string, CauseMapLevel[]>
): void {
	snapshotsByCacheKey.clear();
	for (const [key, levels] of Object.entries(snapshots)) {
		if (levels.length > 0) {
			snapshotsByCacheKey.set(key, cloneLevels(levels));
		}
	}
	state = { levels: [], snapshotVersion: state.snapshotVersion + 1 };
	emit();
}

export function pushCauseMapLevel(level: CauseMapLevel): void {
	state = { ...state, levels: [...state.levels, level] };
	emit();
}
