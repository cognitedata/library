import { useCallback, useEffect, useRef, useState } from "react";

import { useStableByKey } from "@/hooks/useStableByKey";
import type { CauseMapLevel } from "@/stores/causeMapStore";

type CardStatus = "idle" | "evaluating" | "approved" | "rejected";

export interface AnimatedItem {
	key: string;
	label: string;
	status: CardStatus;
	relevant: boolean;
	reason: string;
}

export function useXedFlash(
	animatedItems: AnimatedItem[]
): (key: string) => boolean {
	const flashingRef = useRef<Set<string>>(new Set());
	const handledRef = useRef<Set<string>>(new Set());
	const timersRef = useRef<Map<string, number>>(new Map());
	const [, bump] = useState(0);
	const force = useCallback(() => bump((n) => n + 1), []);

	useEffect(() => {
		for (const item of animatedItems) {
			if (item.status !== "rejected") continue;
			if (handledRef.current.has(item.key)) continue;
			handledRef.current.add(item.key);
			flashingRef.current.add(item.key);
			force();
			const t = window.setTimeout(() => {
				flashingRef.current.delete(item.key);
				timersRef.current.delete(item.key);
				force();
			}, 2000);
			timersRef.current.set(item.key, t);
		}
	}, [animatedItems, force]);

	useEffect(() => {
		const timers = timersRef.current;
		return () => {
			timers.forEach(clearTimeout);
			timers.clear();
		};
	}, []);

	return (key: string) => flashingRef.current.has(key);
}

export function useCauseMapLevelAnimation(level: CauseMapLevel): {
	animatedItems: AnimatedItem[];
	done: boolean;
	isFlashing: (key: string) => boolean;
} {
	const [animatedItems, setAnimatedItems] = useState<AnimatedItem[]>([]);
	const [done, setDone] = useState(false);
	const levelKey = `${level.name}-${level.selectedKey}-${level.evaluations.map((e) => e.key).join(",")}`;

	// Re-run the animation only when the level's contents change, not on every new level object.
	const stableLevel = useStableByKey(level, levelKey);

	useEffect(() => {
		setDone(false);
		const items: AnimatedItem[] = stableLevel.evaluations.map((e) => ({
			...e,
			status: "idle" as CardStatus,
		}));
		setAnimatedItems(items);

		const staggerMs = Math.min(
			380,
			2400 / Math.max(stableLevel.evaluations.length, 1)
		);
		const evalDurationMs = 380;
		const timers: ReturnType<typeof setTimeout>[] = [];

		stableLevel.evaluations.forEach((evaluation, idx) => {
			const startDelay = idx * staggerMs;
			timers.push(
				setTimeout(() => {
					setAnimatedItems((prev) =>
						prev.map((it) =>
							it.key === evaluation.key ? { ...it, status: "evaluating" } : it
						)
					);
				}, startDelay)
			);
			timers.push(
				setTimeout(() => {
					setAnimatedItems((prev) =>
						prev.map((it) =>
							it.key === evaluation.key
								? {
										...it,
										status: evaluation.relevant ? "approved" : "rejected",
									}
								: it
						)
					);
				}, startDelay + evalDurationMs)
			);
		});

		const totalDuration =
			(stableLevel.evaluations.length - 1) * staggerMs + evalDurationMs + 320;
		timers.push(setTimeout(() => setDone(true), totalDuration));

		return () => timers.forEach(clearTimeout);
	}, [stableLevel]);

	const isFlashing = useXedFlash(animatedItems);

	return { animatedItems, done, isFlashing };
}
