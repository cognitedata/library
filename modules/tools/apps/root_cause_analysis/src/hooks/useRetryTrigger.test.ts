import { act, renderHook } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { useRetryTrigger } from "@/hooks/useRetryTrigger";

describe(useRetryTrigger.name, () => {
	it("starts at 0 and increments on each retry call", () => {
		const { result } = renderHook(() => useRetryTrigger());

		expect(result.current[0]).toBe(0);

		act(() => {
			result.current[1]();
		});
		expect(result.current[0]).toBe(1);

		act(() => {
			result.current[1]();
		});
		expect(result.current[0]).toBe(2);
	});

	it("returns a stable retry callback across renders", () => {
		const { result } = renderHook(() => useRetryTrigger());
		const initialRetry = result.current[1];

		act(() => {
			result.current[1]();
		});

		expect(result.current[1]).toBe(initialRetry);
	});
});
