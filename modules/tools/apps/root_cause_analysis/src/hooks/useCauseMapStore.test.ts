import { act, renderHook } from "@testing-library/react";
import { createElement, type ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import {
	CauseMapStoreContext,
	useCauseMapStore,
} from "@/hooks/useCauseMapStore";
import {
	type CauseMapState,
	pushCauseMapLevel,
	resetCauseMap,
} from "@/stores/causeMapStore";

describe(useCauseMapStore.name, () => {
	beforeEach(() => {
		resetCauseMap();
	});

	it("returns the current store snapshot and updates when levels are pushed", () => {
		const { result } = renderHook(() => useCauseMapStore());
		expect(result.current.levels).toEqual([]);

		act(() => {
			pushCauseMapLevel({
				name: "Failure Mode",
				selectedKey: "leak",
				evaluations: [
					{
						key: "leak",
						label: "External leakage",
						relevant: true,
						reason: "Observed oil drip",
					},
				],
			});
		});

		expect(result.current.levels).toHaveLength(1);
		expect(result.current.levels[0]?.selectedKey).toBe("leak");

		act(() => {
			resetCauseMap();
		});

		expect(result.current.levels).toEqual([]);
	});

	it("reads from store dependencies injected via CauseMapStoreContext", () => {
		const snapshot: CauseMapState = {
			snapshotVersion: 1,
			levels: [
				{
					name: "Root Cause",
					selectedKey: "bearing-wear",
					evaluations: [],
				},
			],
		};
		const subscribeCauseMap = vi.fn(() => () => {});
		const getCauseMapSnapshot = vi.fn(() => snapshot);
		const wrapper = ({ children }: { children: ReactNode }) =>
			createElement(
				CauseMapStoreContext.Provider,
				{ value: { subscribeCauseMap, getCauseMapSnapshot } },
				children
			);

		const { result } = renderHook(() => useCauseMapStore(), { wrapper });

		expect(result.current).toBe(snapshot);
		expect(subscribeCauseMap).toHaveBeenCalledTimes(1);
		expect(getCauseMapSnapshot).toHaveBeenCalled();
	});
});
