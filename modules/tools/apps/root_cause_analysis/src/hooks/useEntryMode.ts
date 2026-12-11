import { useEffect, useRef } from "react";

export type StepEntryMode = "use-cached" | "run-fresh";

export interface UseApplyEntryModeOptions {
	enabled: boolean;
	mode: StepEntryMode | null;
	onUseCached: () => Promise<unknown>;
	onRunFresh: () => Promise<unknown>;
	clearMode: () => void;
	/** Called after `onRunFresh` completes if the effect was not cancelled. */
	onAfterRunFresh?: () => void;
	/** If true, only calls `clearMode()` when the effect was not cancelled. */
	clearOnlyIfActive?: boolean;
}

/**
 * Applies a pending `"use-cached"` or `"run-fresh"` step entry mode and clears
 * the mode once the async action finishes.
 */
export function useApplyEntryMode({
	enabled,
	mode,
	onUseCached,
	onRunFresh,
	clearMode,
	onAfterRunFresh,
	clearOnlyIfActive = false,
}: UseApplyEntryModeOptions): void {
	const onUseCachedRef = useRef(onUseCached);
	onUseCachedRef.current = onUseCached;
	const onRunFreshRef = useRef(onRunFresh);
	onRunFreshRef.current = onRunFresh;
	const onAfterRunFreshRef = useRef(onAfterRunFresh);
	onAfterRunFreshRef.current = onAfterRunFresh;

	useEffect(() => {
		if (!enabled || !mode) return;

		const useCached = mode === "use-cached";
		let cancelled = false;

		void (async () => {
			try {
				if (useCached) {
					await onUseCachedRef.current();
				} else {
					await onRunFreshRef.current();
					if (!cancelled) {
						onAfterRunFreshRef.current?.();
					}
				}
			} finally {
				if (!clearOnlyIfActive || !cancelled) {
					clearMode();
				}
			}
		})();

		return () => {
			cancelled = true;
		};
	}, [enabled, mode, clearMode, clearOnlyIfActive]);
}

export interface UseHydrateOnceOptions {
	enabled: boolean;
	sessionKey: string | null | undefined;
	load: () => Promise<unknown>;
	onStart?: () => void;
	onComplete?: (sessionKey: string) => void;
}

/**
 * Runs an async hydration callback at most once per `sessionKey` while enabled.
 */
export function useHydrateOnce({
	enabled,
	sessionKey,
	load,
	onStart,
	onComplete,
}: UseHydrateOnceOptions): void {
	const attemptedKeyRef = useRef<string | null>(null);
	const loadRef = useRef(load);
	loadRef.current = load;
	const onStartRef = useRef(onStart);
	onStartRef.current = onStart;
	const onCompleteRef = useRef(onComplete);
	onCompleteRef.current = onComplete;

	useEffect(() => {
		if (!enabled || !sessionKey) return;
		if (attemptedKeyRef.current === sessionKey) return;

		attemptedKeyRef.current = sessionKey;
		let cancelled = false;
		onStartRef.current?.();

		void (async () => {
			try {
				await loadRef.current();
			} finally {
				if (!cancelled) {
					onCompleteRef.current?.(sessionKey);
				}
			}
		})();

		return () => {
			cancelled = true;
		};
	}, [enabled, sessionKey]);
}
