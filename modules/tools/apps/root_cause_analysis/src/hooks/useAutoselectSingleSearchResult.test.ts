import { renderHook } from "@testing-library/react";
import { createElement, type ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";

import {
	AutoselectSingleSearchResultContext,
	shouldAutoselectSingleSearchResult,
	useAutoselectSingleSearchResult,
} from "@/hooks/useAutoselectSingleSearchResult";

describe(shouldAutoselectSingleSearchResult.name, () => {
	it("returns true only when a single result is ready", () => {
		expect(
			shouldAutoselectSingleSearchResult({
				enabled: true,
				activeQuery: "pump",
				minQueryLength: 2,
				isSearching: false,
				resultCount: 1,
			})
		).toBe(true);

		expect(
			shouldAutoselectSingleSearchResult({
				enabled: true,
				activeQuery: "p",
				minQueryLength: 2,
				isSearching: false,
				resultCount: 1,
			})
		).toBe(false);
	});
});

describe(useAutoselectSingleSearchResult.name, () => {
	it("selects the only result once per query", () => {
		const onSelect = vi.fn();
		const result = { externalId: "pump-1" };

		const { rerender } = renderHook(
			(props: { query: string }) =>
				useAutoselectSingleSearchResult({
					enabled: true,
					activeQuery: props.query,
					minQueryLength: 2,
					isSearching: false,
					results: [result],
					onSelect,
				}),
			{ initialProps: { query: "pump" } }
		);

		expect(onSelect).toHaveBeenCalledTimes(1);
		expect(onSelect).toHaveBeenCalledWith(result);

		rerender({ query: "pump" });
		expect(onSelect).toHaveBeenCalledTimes(1);

		rerender({ query: "pump-2" });
		expect(onSelect).toHaveBeenCalledTimes(2);
	});

	it("does not select when multiple results are returned", () => {
		const onSelect = vi.fn();

		renderHook(() =>
			useAutoselectSingleSearchResult({
				enabled: true,
				activeQuery: "pump",
				minQueryLength: 2,
				isSearching: false,
				results: [{ id: "1" }, { id: "2" }],
				onSelect,
			})
		);

		expect(onSelect).not.toHaveBeenCalled();
	});

	it("uses useOnValueChange injected via AutoselectSingleSearchResultContext", () => {
		const useOnValueChange = vi.fn();
		const onSelect = vi.fn();
		const wrapper = ({ children }: { children: ReactNode }) =>
			createElement(
				AutoselectSingleSearchResultContext.Provider,
				{ value: { useOnValueChange } },
				children
			);

		renderHook(
			() =>
				useAutoselectSingleSearchResult({
					enabled: true,
					activeQuery: "pump",
					minQueryLength: 2,
					isSearching: false,
					results: [{ id: "1" }],
					resetKey: "reset-1",
					onSelect,
				}),
			{ wrapper }
		);

		expect(useOnValueChange).toHaveBeenCalledWith(
			"reset-1",
			expect.any(Function)
		);
	});
});
