import { act, renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
	type AnimatedItem,
	useCauseMapLevelAnimation,
	useXedFlash,
} from "@/hooks/useCauseMapAnimations";
import type { CauseMapLevel } from "@/stores/causeMapStore";

const sampleLevel: CauseMapLevel = {
	name: "Failure Mode",
	selectedKey: "e1",
	evaluations: [
		{ key: "e1", label: "Overload", relevant: true, reason: "High load" },
		{ key: "e2", label: "Corrosion", relevant: false, reason: "Not observed" },
	],
};

describe(useXedFlash.name, () => {
	beforeEach(() => {
		vi.useFakeTimers();
	});

	afterEach(() => {
		vi.useRealTimers();
	});

	it("flashes rejected items for 2000ms and clears them afterward", () => {
		const rejectedItem: AnimatedItem = {
			key: "e2",
			label: "Corrosion",
			status: "rejected",
			relevant: false,
			reason: "Not observed",
		};

		const { result } = renderHook(({ items }) => useXedFlash(items), {
			initialProps: { items: [rejectedItem] },
		});

		expect(result.current("e2")).toBe(true);

		act(() => {
			vi.advanceTimersByTime(1999);
		});
		expect(result.current("e2")).toBe(true);

		act(() => {
			vi.advanceTimersByTime(1);
		});
		expect(result.current("e2")).toBe(false);
	});

	it("does not flash non-rejected items", () => {
		const approvedItem: AnimatedItem = {
			key: "e1",
			label: "Overload",
			status: "approved",
			relevant: true,
			reason: "High load",
		};

		const { result } = renderHook(() => useXedFlash([approvedItem]));

		expect(result.current("e1")).toBe(false);
	});
});

describe(useCauseMapLevelAnimation.name, () => {
	beforeEach(() => {
		vi.useFakeTimers();
	});

	afterEach(() => {
		vi.useRealTimers();
	});

	it("transitions items from idle to evaluating to approved/rejected and marks done", () => {
		const { result } = renderHook(() => useCauseMapLevelAnimation(sampleLevel));

		expect(result.current.done).toBe(false);
		expect(result.current.animatedItems.map((i) => i.status)).toEqual([
			"idle",
			"idle",
		]);

		// First item starts evaluating at t=0
		act(() => {
			vi.advanceTimersByTime(1);
		});
		expect(result.current.animatedItems[0]?.status).toBe("evaluating");
		expect(result.current.animatedItems[1]?.status).toBe("idle");

		// First item approved at t=380, second item starts evaluating at t=380
		act(() => {
			vi.advanceTimersByTime(380);
		});
		expect(result.current.animatedItems[0]?.status).toBe("approved");
		expect(result.current.animatedItems[1]?.status).toBe("evaluating");

		// Second item rejected at t=760 and starts flashing
		act(() => {
			vi.advanceTimersByTime(380);
		});
		expect(result.current.animatedItems[1]?.status).toBe("rejected");
		expect(result.current.isFlashing("e2")).toBe(true);

		// Animation completes at t=380 + 380 + 320 = 1080
		act(() => {
			vi.advanceTimersByTime(320);
		});
		expect(result.current.done).toBe(true);
	});

	it("restarts animation when level contents change", () => {
		const { result, rerender } = renderHook(
			({ level }) => useCauseMapLevelAnimation(level),
			{ initialProps: { level: sampleLevel } }
		);

		act(() => {
			vi.advanceTimersByTime(2000);
		});
		expect(result.current.done).toBe(true);

		rerender({
			level: {
				...sampleLevel,
				evaluations: [
					...sampleLevel.evaluations,
					{ key: "e3", label: "Wear", relevant: false, reason: "" },
				],
			},
		});

		expect(result.current.done).toBe(false);
		expect(result.current.animatedItems).toHaveLength(3);
	});
});
