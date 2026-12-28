import { act, renderHook } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// EvidencePreviewProvider triggers a module-level PDF renderer prefetch on mount.
vi.mock("@/cognite-file-viewer/loadPdfRenderer", () => ({
	prefetchPdfRenderer: vi.fn(),
}));

import { prefetchPdfRenderer } from "@/cognite-file-viewer/loadPdfRenderer";
import { EvidencePreviewProvider } from "@/contexts/EvidencePreviewProvider";
import {
	type EvidencePreviewTarget,
	useEvidencePreview,
} from "@/hooks/useEvidencePreview";

const FILE_TARGET: EvidencePreviewTarget = {
	kind: "file",
	ref: { space: "sp_files", externalId: "file-1" },
};

const OTHER_TARGET: EvidencePreviewTarget = {
	kind: "file",
	ref: { space: "sp_files", externalId: "file-2" },
};

describe("EvidencePreviewProvider", () => {
	const wrapper: ComponentType<{ children: ReactNode }> = ({ children }) => (
		<EvidencePreviewProvider>{children}</EvidencePreviewProvider>
	);

	beforeEach(() => {
		vi.clearAllMocks();
	});

	afterEach(() => {
		vi.unstubAllGlobals();
		vi.useRealTimers();
	});

	it("starts with no active preview", () => {
		const { result } = renderHook(() => useEvidencePreview(), { wrapper });

		expect(result.current.preview).toBeNull();
		expect(result.current.isPreviewOpen(FILE_TARGET)).toBe(false);
	});

	it("opens and closes a preview target", () => {
		const { result } = renderHook(() => useEvidencePreview(), { wrapper });

		act(() => {
			result.current.openPreview(FILE_TARGET);
		});

		expect(result.current.preview).toEqual(FILE_TARGET);
		expect(result.current.isPreviewOpen(FILE_TARGET)).toBe(true);
		expect(result.current.isPreviewOpen(OTHER_TARGET)).toBe(false);

		act(() => {
			result.current.closePreview();
		});

		expect(result.current.preview).toBeNull();
		expect(result.current.isPreviewOpen(FILE_TARGET)).toBe(false);
	});

	it("toggles preview open, switches to a different target, and closes on same target", () => {
		const { result } = renderHook(() => useEvidencePreview(), { wrapper });

		act(() => {
			result.current.togglePreview(FILE_TARGET);
		});
		expect(result.current.preview).toEqual(FILE_TARGET);

		act(() => {
			result.current.togglePreview(OTHER_TARGET);
		});
		expect(result.current.preview).toEqual(OTHER_TARGET);

		act(() => {
			result.current.togglePreview(OTHER_TARGET);
		});
		expect(result.current.preview).toBeNull();
	});

	it("schedules and cancels prefetchPdfRenderer via requestIdleCallback when available", () => {
		let scheduledCallback: IdleRequestCallback | undefined;
		const requestIdle = vi.fn((cb: IdleRequestCallback) => {
			scheduledCallback = cb;
			return 42;
		});
		const cancelIdle = vi.fn();
		vi.stubGlobal("requestIdleCallback", requestIdle);
		vi.stubGlobal("cancelIdleCallback", cancelIdle);

		const { unmount } = renderHook(() => useEvidencePreview(), { wrapper });

		expect(requestIdle).toHaveBeenCalledTimes(1);
		scheduledCallback?.({
			didTimeout: false,
			timeRemaining: () => 50,
		});
		expect(prefetchPdfRenderer).toHaveBeenCalledTimes(1);

		unmount();
		expect(cancelIdle).toHaveBeenCalledWith(42);
	});

	it("falls back to setTimeout for prefetchPdfRenderer when requestIdleCallback is unavailable", () => {
		vi.useFakeTimers();
		vi.stubGlobal("requestIdleCallback", undefined);

		renderHook(() => useEvidencePreview(), { wrapper });

		expect(prefetchPdfRenderer).not.toHaveBeenCalled();
		vi.runAllTimers();
		expect(prefetchPdfRenderer).toHaveBeenCalledTimes(1);
	});

	it("throws when useEvidencePreview is used outside EvidencePreviewProvider", () => {
		expect(() => renderHook(() => useEvidencePreview())).toThrow(
			"useEvidencePreview must be used within EvidencePreviewProvider"
		);
	});
});
