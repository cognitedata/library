import { act, renderHook } from "@testing-library/react";
import { beforeEach, describe, expect, it } from "vitest";

import { useCauseMapStore } from "@/hooks/useCauseMapStore";
import { pushCauseMapLevel, resetCauseMap } from "@/stores/causeMapStore";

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
});
