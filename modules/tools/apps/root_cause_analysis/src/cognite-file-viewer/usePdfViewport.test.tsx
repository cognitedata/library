import { act, renderHook } from "@testing-library/react";
import type { PageCallback } from "react-pdf/dist/shared/types.js";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { usePdfViewport } from "./usePdfViewport";

const mockHandlePanChange = vi.fn();

// Isolates PDF viewport hook tests from DOM pointer/wheel viewport mechanics
vi.mock("./useViewport", () => ({
	useViewport: vi.fn(() => ({
		currentZoom: 1.5,
		effectivePan: { x: 10, y: 20 },
		containerDims: { width: 1000, height: 800 },
		viewportRef: vi.fn(),
		cursor: "grab",
		handleZoomChange: vi.fn(),
		handlePanChange: mockHandlePanChange,
	})),
	computeBaseWidth: vi.fn(() => 640),
}));

const disconnectSpy = vi.fn();
const observeSpy = vi.fn();
let latestResizeCallback: ResizeObserverCallback | null = null;

class MockResizeObserver implements ResizeObserver {
	constructor(callback: ResizeObserverCallback) {
		latestResizeCallback = callback;
	}

	observe(target: Element) {
		observeSpy(target);
	}

	unobserve() {}

	disconnect() {
		disconnectSpy();
	}
}

describe(usePdfViewport.name, () => {
	beforeEach(() => {
		vi.clearAllMocks();
		latestResizeCallback = null;
		vi.stubGlobal("ResizeObserver", MockResizeObserver);
	});

	afterEach(() => {
		vi.unstubAllGlobals();
	});

	it("tracks page wrapper dimensions with ResizeObserver and disconnects on unmount", () => {
		const { result, unmount } = renderHook(() =>
			usePdfViewport({ fitMode: "width" })
		);

		const div = document.createElement("div");
		Object.defineProperty(div, "clientWidth", {
			value: 500,
			configurable: true,
		});
		Object.defineProperty(div, "clientHeight", {
			value: 700,
			configurable: true,
		});

		act(() => {
			result.current.pageWrapperRef(div);
		});

		expect(observeSpy).toHaveBeenCalledWith(div);
		expect(result.current.pageDims).toEqual({ width: 500, height: 700 });

		Object.defineProperty(div, "clientWidth", {
			value: 600,
			configurable: true,
		});
		act(() => {
			latestResizeCallback?.([], new MockResizeObserver(() => {}));
		});

		expect(result.current.pageDims).toEqual({ width: 600, height: 700 });

		unmount();
		expect(disconnectSpy).toHaveBeenCalled();
	});

	it("tracks natural page size on page load and clamps page number on document load", () => {
		const onDocumentLoad = vi.fn();
		const onPageChange = vi.fn();

		const { result } = renderHook(() =>
			usePdfViewport({
				page: 5,
				onPageChange,
				onDocumentLoad,
			})
		);

		act(() => {
			result.current.handlePageLoadSuccess({
				originalWidth: 800,
				originalHeight: 600,
			} as PageCallback);
		});

		expect(result.current.pageNaturalSize).toEqual({
			width: 800,
			height: 600,
		});
		expect(result.current.baseWidth).toBe(640);

		act(() => {
			result.current.handleLoadSuccess({ numPages: 3 });
		});

		expect(onDocumentLoad).toHaveBeenCalledWith({ numPages: 3 });
		expect(onPageChange).toHaveBeenCalledWith(1);
	});

	it("resets pan offset when currentPage changes", () => {
		const { rerender } = renderHook(({ page }) => usePdfViewport({ page }), {
			initialProps: { page: 1 },
		});

		mockHandlePanChange.mockClear();

		rerender({ page: 2 });

		expect(mockHandlePanChange).toHaveBeenCalledWith({ x: 0, y: 0 });
	});
});
