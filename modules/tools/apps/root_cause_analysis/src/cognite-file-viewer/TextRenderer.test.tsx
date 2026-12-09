import { render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { TextRenderer } from "./TextRenderer";
import { useTextFileContent } from "./useFileViewerMedia";

// Isolates TextRenderer from browser blob/fetch media resolution in useFileViewerMedia.
vi.mock("./useFileViewerMedia", () => ({
	useTextFileContent: vi.fn(),
}));

const mockUseTextFileContent = vi.mocked(useTextFileContent);

const defaultFallbacks = {
	renderLoading: () => <div>Loading file...</div>,
	renderError: (error: Error) => (
		<div>Failed to load file: {error.message}</div>
	),
};

describe("TextRenderer", () => {
	beforeEach(() => {
		vi.clearAllMocks();
	});

	it("renders loading state while content is null", () => {
		mockUseTextFileContent.mockReturnValue({ content: null, error: null });
		render(
			<TextRenderer url="https://files.test/notes.txt" {...defaultFallbacks} />
		);
		expect(screen.getByText("Loading file...")).toBeInTheDocument();
	});

	it("renders error state when loading fails", () => {
		mockUseTextFileContent.mockReturnValue({
			content: null,
			error: new Error("HTTP 500"),
		});
		render(
			<TextRenderer url="https://files.test/notes.txt" {...defaultFallbacks} />
		);
		expect(
			screen.getByText("Failed to load file: HTTP 500")
		).toBeInTheDocument();
	});

	it("renders text content inside a pre element", () => {
		mockUseTextFileContent.mockReturnValue({
			content: "Line 1\nLine 2",
			error: null,
		});
		render(
			<TextRenderer url="https://files.test/notes.txt" {...defaultFallbacks} />
		);
		const pre = screen.getByText(/Line 1/);
		expect(pre.tagName).toBe("PRE");
		expect(pre).toHaveTextContent("Line 1 Line 2");
	});
});
