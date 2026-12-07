import { render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { CogniteFileViewer } from "./CogniteFileViewer";
import { useFileResolver } from "./useFileResolver";

// Isolates viewer unit test from CDF file resolution network calls
vi.mock("./useFileResolver", () => ({
	useFileResolver: vi.fn(),
}));

// Mock the sub-renderers so we can verify they are selected
vi.mock("./loadPdfRenderer", () => ({
	loadPdfRendererModule: () =>
		Promise.resolve({
			PdfRenderer: ({
				url,
				pdfData,
			}: {
				url?: string;
				pdfData?: Uint8Array;
			}) => (
				<div
					data-testid="pdf-renderer"
					data-url={url}
					data-has-bytes={String(!!pdfData)}
				/>
			),
		}),
}));

// Stubs child renderer to verify renderer selection in isolation
vi.mock("./OutlookMessageRenderer", () => ({
	OutlookMessageRenderer: ({ url }: { url: string }) => (
		<div data-testid="outlook-message-renderer" data-url={url} />
	),
}));

const mockUseFileResolver = vi.mocked(useFileResolver);

describe(CogniteFileViewer.name, () => {
	beforeEach(() => {
		vi.clearAllMocks();
	});

	it("renders default loading state when loading", () => {
		mockUseFileResolver.mockReturnValue({
			isLoading: true,
			error: null,
		});

		render(<CogniteFileViewer source={{ type: "internalId", id: 123 }} />);
		expect(screen.getByText("Loading file...")).toBeInTheDocument();
	});

	it("renders custom loading state if provided", () => {
		mockUseFileResolver.mockReturnValue({
			isLoading: true,
			error: null,
		});

		render(
			<CogniteFileViewer
				source={{ type: "internalId", id: 123 }}
				renderLoading={() => (
					<div data-testid="custom-loader">Custom Loading...</div>
				)}
			/>
		);
		expect(screen.getByTestId("custom-loader")).toBeInTheDocument();
	});

	it("renders error state on resolution failure", () => {
		mockUseFileResolver.mockReturnValue({
			isLoading: false,
			error: new Error("Network error"),
		});

		render(<CogniteFileViewer source={{ type: "internalId", id: 123 }} />);
		expect(
			screen.getByText("Failed to load file: Network error")
		).toBeInTheDocument();
	});

	it("renders custom error state if provided", () => {
		mockUseFileResolver.mockReturnValue({
			isLoading: false,
			error: new Error("Network error"),
		});

		render(
			<CogniteFileViewer
				source={{ type: "internalId", id: 123 }}
				renderError={(err) => (
					<div data-testid="custom-error">{err.message}</div>
				)}
			/>
		);
		expect(screen.getByTestId("custom-error")).toHaveTextContent(
			"Network error"
		);
	});

	it("renders PDF renderer when type is pdf", async () => {
		mockUseFileResolver.mockReturnValue({
			isLoading: false,
			error: null,
			url: "https://cdf.test/file.pdf",
			mimeType: "application/pdf",
		});

		render(
			<CogniteFileViewer
				source={{ type: "url", url: "https://cdf.test/file.pdf" }}
			/>
		);

		const pdfRenderer = await screen.findByTestId("pdf-renderer");
		expect(pdfRenderer).toBeInTheDocument();
		expect(pdfRenderer).toHaveAttribute(
			"data-url",
			"https://cdf.test/file.pdf"
		);
	});

	it("renders OutlookMessageRenderer when type is email", () => {
		mockUseFileResolver.mockReturnValue({
			isLoading: false,
			error: null,
			url: "https://cdf.test/email.msg",
			mimeType: "application/vnd.ms-outlook",
		});

		render(
			<CogniteFileViewer
				source={{ type: "url", url: "https://cdf.test/email.msg" }}
			/>
		);
		expect(screen.getByTestId("outlook-message-renderer")).toBeInTheDocument();
		expect(screen.getByTestId("outlook-message-renderer")).toHaveAttribute(
			"data-url",
			"https://cdf.test/email.msg"
		);
	});

	it("renders text content directly when type is text", async () => {
		mockUseFileResolver.mockReturnValue({
			isLoading: false,
			error: null,
			url: "https://cdf.test/notes.txt",
			mimeType: "text/plain",
		});

		// Mock fetch for text content
		const mockFetch = vi.fn().mockResolvedValue({
			ok: true,
			text: () => Promise.resolve("Hello world"),
		});
		vi.stubGlobal("fetch", mockFetch);

		render(
			<CogniteFileViewer
				source={{ type: "url", url: "https://cdf.test/notes.txt" }}
			/>
		);

		const textNode = await screen.findByText("Hello world");
		expect(textNode).toBeInTheDocument();
		expect(mockFetch).toHaveBeenCalledWith("https://cdf.test/notes.txt");

		vi.unstubAllGlobals();
	});

	it("renders default unsupported file type message when type is unsupported", () => {
		mockUseFileResolver.mockReturnValue({
			isLoading: false,
			error: null,
			url: "https://cdf.test/data.zip",
			mimeType: "application/zip",
		});

		render(
			<CogniteFileViewer
				source={{ type: "url", url: "https://cdf.test/data.zip" }}
			/>
		);
		expect(
			screen.getByText("Unsupported file type: application/zip")
		).toBeInTheDocument();
	});

	it("renders custom unsupported view if provided", () => {
		mockUseFileResolver.mockReturnValue({
			isLoading: false,
			error: null,
			url: "https://cdf.test/data.zip",
			mimeType: "application/zip",
		});

		render(
			<CogniteFileViewer
				source={{ type: "url", url: "https://cdf.test/data.zip" }}
				renderUnsupported={(mime) => (
					<div data-testid="custom-unsupported">{mime}</div>
				)}
			/>
		);
		expect(screen.getByTestId("custom-unsupported")).toHaveTextContent(
			"application/zip"
		);
	});
});
