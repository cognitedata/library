import { fireEvent, render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { ImageRenderer } from "./ImageRenderer";
import { useImageDisplay } from "./useFileViewerMedia";

// Isolates ImageRenderer from browser blob/fetch media resolution in useFileViewerMedia.
vi.mock("./useFileViewerMedia", () => ({
	useImageDisplay: vi.fn(),
}));

const mockUseImageDisplay = vi.mocked(useImageDisplay);

const defaultFallbacks = {
	renderLoading: () => <div>Loading file...</div>,
	renderError: (error: Error) => (
		<div>Failed to load file: {error.message}</div>
	),
};

describe("ImageRenderer", () => {
	beforeEach(() => {
		vi.clearAllMocks();
	});

	it("renders loading fallback while displayUrl is not ready", () => {
		mockUseImageDisplay.mockReturnValue({
			displayUrl: null,
			naturalSize: null,
			error: null,
		});
		render(
			<ImageRenderer
				url="https://files.test/a.png"
				mimeType="image/png"
				{...defaultFallbacks}
			/>
		);
		expect(screen.getByText("Loading file...")).toBeInTheDocument();
	});

	it("renders error fallback when image display fails", () => {
		mockUseImageDisplay.mockReturnValue({
			displayUrl: null,
			naturalSize: null,
			error: new Error("Decode failed"),
		});
		render(
			<ImageRenderer
				url="https://files.test/a.png"
				mimeType="image/png"
				{...defaultFallbacks}
			/>
		);
		expect(
			screen.getByText("Failed to load file: Decode failed")
		).toBeInTheDocument();
	});

	it("renders measured image scaled by zoom", () => {
		mockUseImageDisplay.mockReturnValue({
			displayUrl: "blob:img-1",
			naturalSize: { width: 200, height: 100 },
			error: null,
		});
		render(
			<ImageRenderer
				url="https://files.test/a.png"
				mimeType="image/png"
				zoom={2}
				{...defaultFallbacks}
			/>
		);

		expect(document.querySelector("img")).toHaveStyle({ width: "400px" });
	});

	it("reports decode error when the img element fires onError", () => {
		mockUseImageDisplay.mockReturnValue({
			displayUrl: "blob:img-2",
			naturalSize: null,
			error: null,
		});
		render(
			<ImageRenderer
				url="https://files.test/b.png"
				mimeType="image/png"
				{...defaultFallbacks}
			/>
		);
		const img = document.querySelector("img");
		expect(img).not.toBeNull();
		if (img) fireEvent.error(img);
		expect(
			screen.getByText(
				"Failed to load file: Failed to decode image for preview"
			)
		).toBeInTheDocument();
	});
});
