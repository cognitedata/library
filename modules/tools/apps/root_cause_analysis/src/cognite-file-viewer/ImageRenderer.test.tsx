import { fireEvent, render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { ImageRenderer } from "./ImageRenderer";
import { useImageDisplay } from "./useFileViewerMedia";

// Isolates ImageRenderer from browser blob/fetch media resolution in useFileViewerMedia.
vi.mock("./useFileViewerMedia", () => ({
	useImageDisplay: vi.fn(),
}));

const mockUseImageDisplay = vi.mocked(useImageDisplay);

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
			<ImageRenderer url="https://files.test/a.png" mimeType="image/png" />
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
			<ImageRenderer url="https://files.test/a.png" mimeType="image/png" />
		);
		expect(
			screen.getByText("Failed to load file: Decode failed")
		).toBeInTheDocument();
	});

	it("renders measured image and invokes renderOverlay with rotated dimensions", () => {
		mockUseImageDisplay.mockReturnValue({
			displayUrl: "blob:img-1",
			naturalSize: { width: 200, height: 100 },
			error: null,
		});
		const renderOverlay = vi.fn(() => <div data-testid="overlay" />);
		render(
			<ImageRenderer
				url="https://files.test/a.png"
				mimeType="image/png"
				zoom={2}
				rotation={90}
				renderOverlay={renderOverlay}
			/>
		);

		expect(screen.getByTestId("overlay")).toBeInTheDocument();
		expect(renderOverlay).toHaveBeenCalledWith({
			width: 200,
			height: 400,
			originalWidth: 200,
			originalHeight: 100,
			pageNumber: 1,
			rotation: 90,
		});
	});

	it("reports decode error when the img element fires onError", () => {
		mockUseImageDisplay.mockReturnValue({
			displayUrl: "blob:img-2",
			naturalSize: null,
			error: null,
		});
		render(
			<ImageRenderer url="https://files.test/b.png" mimeType="image/png" />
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
