import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { CogniteFileViewer } from "./CogniteFileViewer";
import { decodeTiffFirstPage } from "./decodeTiff";
import type { CogniteFileViewerProps } from "./types";
import { useFileResolver } from "./useFileResolver";

// Isolates viewer render test from CDF file resolution network calls
vi.mock("./useFileResolver", () => ({ useFileResolver: vi.fn() }));
// Third-party/binary TIFF decoding stubbed for unit test isolation
vi.mock("./decodeTiff", () => ({ decodeTiffFirstPage: vi.fn() }));
// Stubs lazy PDF renderer loader to avoid heavy pdfjs dependency in happy-dom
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

const mockResolver = vi.mocked(useFileResolver);
const mockDecodeTiff = vi.mocked(decodeTiffFirstPage);
const IMAGE_URL = "https://files.test/pic.png";
const source = { space: "cdf_cdm", externalId: "pic-1" };

const defaultFallbacks: Pick<
	CogniteFileViewerProps,
	"renderLoading" | "renderError" | "renderUnsupported"
> = {
	renderLoading: () => <div>Loading file...</div>,
	renderError: (error) => <div>Failed to load file: {error.message}</div>,
	renderUnsupported: (mimeType) => (
		<div>Unsupported file type{mimeType ? `: ${mimeType}` : ""}</div>
	),
};

function renderViewer(props: Partial<CogniteFileViewerProps> = {}) {
	return render(
		<CogniteFileViewer source={source} {...defaultFallbacks} {...props} />
	);
}

function resolveAs(mimeType: string, url: string | undefined = IMAGE_URL) {
	mockResolver.mockReturnValue({
		isLoading: false,
		error: null,
		url,
		mimeType,
	});
}

function stubImageFetch(
	response: object | Error = { ok: true, blob: async () => new Blob(["x"]) }
) {
	const fetchMock = vi.fn(async () => {
		if (response instanceof Error) throw response;
		return response;
	});
	vi.stubGlobal("fetch", fetchMock);
	return fetchMock;
}

async function findHiddenImage(): Promise<HTMLImageElement> {
	await waitFor(() => expect(document.querySelector("img")).not.toBeNull());
	const img = document.querySelector("img");
	if (!img) throw new Error("image not rendered");
	return img;
}

function loadImage(img: HTMLImageElement, width: number, height: number) {
	Object.defineProperty(img, "naturalWidth", {
		value: width,
		configurable: true,
	});
	Object.defineProperty(img, "naturalHeight", {
		value: height,
		configurable: true,
	});
	fireEvent.load(img);
}

describe("CogniteFileViewer dispatch", () => {
	beforeEach(() => {
		vi.clearAllMocks();
	});

	afterEach(() => {
		vi.unstubAllGlobals();
	});

	it("renders loading state when loading", () => {
		mockResolver.mockReturnValue({ isLoading: true, error: null });
		renderViewer({
			renderLoading: () => (
				<div data-testid="custom-loader">Custom Loading...</div>
			),
		});
		expect(screen.getByTestId("custom-loader")).toBeInTheDocument();
	});

	it("renders error state on resolution failure", () => {
		mockResolver.mockReturnValue({
			isLoading: false,
			error: new Error("Network error"),
		});
		renderViewer({
			renderError: (err) => <div data-testid="custom-error">{err.message}</div>,
		});
		expect(screen.getByTestId("custom-error")).toHaveTextContent(
			"Network error"
		);
	});

	it("renders PDF renderer when type is pdf", async () => {
		resolveAs("application/pdf", "https://cdf.test/file.pdf");
		renderViewer();

		const pdfRenderer = await screen.findByTestId("pdf-renderer");
		expect(pdfRenderer).toBeInTheDocument();
		expect(pdfRenderer).toHaveAttribute(
			"data-url",
			"https://cdf.test/file.pdf"
		);
	});

	it("renders OutlookMessageRenderer when type is email", () => {
		resolveAs("application/vnd.ms-outlook", "https://cdf.test/email.msg");
		renderViewer();

		expect(screen.getByTestId("outlook-message-renderer")).toHaveAttribute(
			"data-url",
			"https://cdf.test/email.msg"
		);
	});

	it("renders text content directly when type is text", async () => {
		resolveAs("text/plain", "https://cdf.test/notes.txt");
		const mockFetch = vi.fn().mockResolvedValue({
			ok: true,
			text: () => Promise.resolve("Hello world"),
		});
		vi.stubGlobal("fetch", mockFetch);

		renderViewer();

		expect(await screen.findByText("Hello world")).toBeInTheDocument();
		expect(mockFetch).toHaveBeenCalledWith("https://cdf.test/notes.txt");
	});

	it("renders unsupported view when type is unsupported", () => {
		resolveAs("application/zip", "https://cdf.test/data.zip");
		renderViewer({
			renderUnsupported: (mime) => (
				<div data-testid="custom-unsupported">{mime}</div>
			),
		});
		expect(screen.getByTestId("custom-unsupported")).toHaveTextContent(
			"application/zip"
		);
	});
});

describe("CogniteFileViewer image rendering", () => {
	beforeEach(() => {
		vi.clearAllMocks();
		URL.createObjectURL = vi.fn(() => "blob:preview");
		URL.revokeObjectURL = vi.fn();
	});

	afterEach(() => {
		vi.unstubAllGlobals();
	});

	it("shows a loading state while measuring, then the image at its natural width", async () => {
		resolveAs("image/png");
		stubImageFetch();
		renderViewer();

		const img = await findHiddenImage();
		expect(screen.getByText("Loading file...")).toBeInTheDocument();

		loadImage(img, 400, 200);

		await waitFor(() =>
			expect(screen.queryByText("Loading file...")).not.toBeInTheDocument()
		);
		expect(document.querySelector("img")).toHaveStyle({ width: "400px" });
	});

	it("applies zoom when rendering an image", async () => {
		resolveAs("image/png");
		stubImageFetch();
		renderViewer({ zoom: 2 });

		loadImage(await findHiddenImage(), 300, 150);

		await waitFor(() =>
			expect(document.querySelector("img")).toHaveStyle({ width: "600px" })
		);
	});

	it("reports an HTTP failure with renderError", async () => {
		resolveAs("image/png");
		stubImageFetch({ ok: false, status: 500 });
		renderViewer();
		expect(
			await screen.findByText("Failed to load file: HTTP 500")
		).toBeInTheDocument();
	});

	it("wraps a non-Error rejection", async () => {
		resolveAs("image/png");
		vi.stubGlobal("fetch", vi.fn().mockRejectedValue("offline"));
		renderViewer();

		expect(
			await screen.findByText("Failed to load file: offline")
		).toBeInTheDocument();
	});

	it("reports an image that the browser cannot decode", async () => {
		resolveAs("image/png");
		stubImageFetch();
		renderViewer();

		fireEvent.error(await findHiddenImage());

		expect(
			await screen.findByText(
				"Failed to load file: Failed to decode image for preview"
			)
		).toBeInTheDocument();
	});

	it("decodes TIFF files client-side and uses the decoded size", async () => {
		resolveAs("image/tiff");
		stubImageFetch();
		mockDecodeTiff.mockResolvedValue({
			dataUrl: "data:image/png;base64,AAAA",
			width: 120,
			height: 80,
		});
		renderViewer();

		await waitFor(() =>
			expect(document.querySelector("img")).toHaveStyle({ width: "120px" })
		);
		expect(document.querySelector("img")).toHaveAttribute(
			"src",
			"data:image/png;base64,AAAA"
		);
	});

	it("reports a TIFF decoding failure", async () => {
		resolveAs("image/tiff");
		stubImageFetch();
		mockDecodeTiff.mockRejectedValue(new Error("bad tiff"));
		renderViewer();

		expect(
			await screen.findByText("Failed to load file: bad tiff")
		).toBeInTheDocument();
	});

	it("revokes the object URL when the viewer unmounts", async () => {
		resolveAs("image/png");
		stubImageFetch();
		const { unmount } = renderViewer();
		await findHiddenImage();

		unmount();

		expect(URL.revokeObjectURL).toHaveBeenCalledWith("blob:preview");
	});
});

describe("CogniteFileViewer text rendering failures", () => {
	afterEach(() => {
		vi.unstubAllGlobals();
	});

	it("reports an HTTP error", async () => {
		resolveAs("text/plain", "https://files.test/a.txt");
		vi.stubGlobal(
			"fetch",
			vi.fn().mockResolvedValue({ ok: false, status: 403 })
		);
		renderViewer();

		expect(
			await screen.findByText("Failed to load file: HTTP 403")
		).toBeInTheDocument();
	});

	it("wraps a non-Error rejection and shows loading first", async () => {
		resolveAs("text/plain", "https://files.test/a.txt");
		vi.stubGlobal("fetch", vi.fn().mockRejectedValue("down"));
		renderViewer();

		expect(screen.getByText("Loading file...")).toBeInTheDocument();
		expect(
			await screen.findByText("Failed to load file: down")
		).toBeInTheDocument();
	});
});

describe("CogniteFileViewer without a download URL", () => {
	it.each(["image/png", "text/plain", "application/vnd.ms-outlook"])(
		"reports a missing URL for %s",
		(mimeType) => {
			mockResolver.mockReturnValue({
				isLoading: false,
				error: null,
				pdfData: new Uint8Array([1]),
				mimeType,
			});
			renderViewer();

			expect(
				screen.getByText("Failed to load file: No URL resolved")
			).toBeInTheDocument();
		}
	);

	it("renders a PDF from bytes alone, and the unsupported notice without a mime type", async () => {
		mockResolver.mockReturnValue({
			isLoading: false,
			error: null,
			pdfData: new Uint8Array([1]),
			mimeType: "application/pdf",
		});
		const { unmount } = renderViewer();
		expect(await screen.findByTestId("pdf-renderer")).toHaveAttribute(
			"data-has-bytes",
			"true"
		);
		unmount();

		mockResolver.mockReturnValue({
			isLoading: false,
			error: null,
			url: IMAGE_URL,
		});
		renderViewer();
		expect(screen.getByText("Unsupported file type")).toBeInTheDocument();
	});
});
