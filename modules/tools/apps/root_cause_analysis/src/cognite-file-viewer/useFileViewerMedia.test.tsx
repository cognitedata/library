import { renderHook, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { decodeTiffFirstPage } from "./decodeTiff";
import { useImageDisplay, useTextFileContent } from "./useFileViewerMedia";

// Stubs binary TIFF decoding to isolate hook fetch and lifecycle logic
vi.mock("./decodeTiff", () => ({
	decodeTiffFirstPage: vi.fn(),
}));

const mockDecodeTiff = vi.mocked(decodeTiffFirstPage);

describe(useImageDisplay.name, () => {
	beforeEach(() => {
		vi.clearAllMocks();
		URL.createObjectURL = vi.fn(() => "blob:image-preview");
		URL.revokeObjectURL = vi.fn();
	});

	afterEach(() => {
		vi.unstubAllGlobals();
	});

	it("fetches an image blob, creates an object URL, and revokes it on unmount", async () => {
		const blob = new Blob(["png-bytes"], { type: "image/png" });
		const mockFetch = vi.fn().mockResolvedValue({
			ok: true,
			blob: () => Promise.resolve(blob),
		});
		vi.stubGlobal("fetch", mockFetch);

		const { result, unmount } = renderHook(() =>
			useImageDisplay("https://files.test/pic.png", "image/png")
		);

		expect(result.current).toEqual({
			displayUrl: null,
			naturalSize: null,
			error: null,
		});

		await waitFor(() =>
			expect(result.current.displayUrl).toBe("blob:image-preview")
		);
		expect(result.current.naturalSize).toBeNull();
		expect(result.current.error).toBeNull();
		expect(mockFetch).toHaveBeenCalledWith("https://files.test/pic.png");
		expect(URL.createObjectURL).toHaveBeenCalledWith(blob);

		unmount();
		expect(URL.revokeObjectURL).toHaveBeenCalledWith("blob:image-preview");
	});

	it("decodes TIFF blobs client-side and returns natural dimensions", async () => {
		const blob = new Blob(["tiff-bytes"], { type: "image/tiff" });
		vi.stubGlobal(
			"fetch",
			vi.fn().mockResolvedValue({
				ok: true,
				blob: () => Promise.resolve(blob),
			})
		);
		mockDecodeTiff.mockResolvedValue({
			dataUrl: "data:image/png;base64,AAAA",
			width: 320,
			height: 240,
		});

		const { result } = renderHook(() =>
			useImageDisplay("https://files.test/scan.tiff", "image/tiff")
		);

		await waitFor(() =>
			expect(result.current.displayUrl).toBe("data:image/png;base64,AAAA")
		);
		expect(result.current.naturalSize).toEqual({ width: 320, height: 240 });
		expect(result.current.error).toBeNull();
		expect(URL.createObjectURL).not.toHaveBeenCalled();
	});

	it("reports HTTP errors and wraps non-Error rejections", async () => {
		vi.stubGlobal(
			"fetch",
			vi.fn().mockResolvedValue({ ok: false, status: 502 })
		);

		const { result, rerender } = renderHook(
			({ url }) => useImageDisplay(url, "image/png"),
			{ initialProps: { url: "https://files.test/a.png" } }
		);

		await waitFor(() => expect(result.current.error?.message).toBe("HTTP 502"));

		vi.stubGlobal("fetch", vi.fn().mockRejectedValue("network down"));
		rerender({ url: "https://files.test/b.png" });

		await waitFor(() =>
			expect(result.current.error?.message).toBe("network down")
		);
	});
});

describe(useTextFileContent.name, () => {
	afterEach(() => {
		vi.unstubAllGlobals();
	});

	it("fetches and returns text content", async () => {
		const mockFetch = vi.fn().mockResolvedValue({
			ok: true,
			text: () => Promise.resolve("Log entry 1"),
		});
		vi.stubGlobal("fetch", mockFetch);

		const { result } = renderHook(() =>
			useTextFileContent("https://files.test/log.txt")
		);

		expect(result.current).toEqual({ content: null, error: null });

		await waitFor(() => expect(result.current.content).toBe("Log entry 1"));
		expect(result.current.error).toBeNull();
		expect(mockFetch).toHaveBeenCalledWith("https://files.test/log.txt");
	});

	it("reports HTTP failures and wraps non-Error rejections", async () => {
		vi.stubGlobal(
			"fetch",
			vi.fn().mockResolvedValue({ ok: false, status: 404 })
		);

		const { result, rerender } = renderHook(
			({ url }) => useTextFileContent(url),
			{ initialProps: { url: "https://files.test/missing.txt" } }
		);

		await waitFor(() => expect(result.current.error?.message).toBe("HTTP 404"));

		vi.stubGlobal("fetch", vi.fn().mockRejectedValue("offline"));
		rerender({ url: "https://files.test/offline.txt" });

		await waitFor(() => expect(result.current.error?.message).toBe("offline"));
	});
});
