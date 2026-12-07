import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { CogniteFileViewer } from "./CogniteFileViewer";
import { decodeTiffFirstPage } from "./decodeTiff";
import { useFileResolver } from "./useFileResolver";

// Isolates viewer render test from CDF file resolution network calls
vi.mock("./useFileResolver", () => ({ useFileResolver: vi.fn() }));
// Third-party/binary TIFF decoding stubbed for unit test isolation
vi.mock("./decodeTiff", () => ({ decodeTiffFirstPage: vi.fn() }));
// Stubs lazy PDF renderer loader to avoid heavy pdfjs dependency in happy-dom
vi.mock("./loadPdfRenderer", () => ({
	loadPdfRendererModule: () =>
		Promise.resolve({
			PdfRenderer: ({ pdfData }: { pdfData?: Uint8Array }) => (
				<div data-testid="pdf-renderer" data-has-bytes={String(!!pdfData)} />
			),
		}),
}));

const mockResolver = vi.mocked(useFileResolver);
const mockDecodeTiff = vi.mocked(decodeTiffFirstPage);
const IMAGE_URL = "https://files.test/pic.png";
const source = { type: "url", url: IMAGE_URL } as const;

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
		render(<CogniteFileViewer source={source} />);

		const img = await findHiddenImage();
		expect(screen.getByText("Loading file...")).toBeInTheDocument();

		loadImage(img, 400, 200);

		await waitFor(() =>
			expect(screen.queryByText("Loading file...")).not.toBeInTheDocument()
		);
		expect(document.querySelector("img")).toHaveStyle({ width: "400px" });
	});

	it("uses a custom loading renderer while the image downloads", () => {
		resolveAs("image/png");
		stubImageFetch();
		render(
			<CogniteFileViewer
				source={source}
				renderLoading={() => <div>Custom wait</div>}
			/>
		);

		expect(screen.getByText("Custom wait")).toBeInTheDocument();
	});

	it("applies zoom, pan, rotation and the overlay renderer", async () => {
		resolveAs("image/png");
		stubImageFetch();
		const renderOverlay = vi.fn(() => <div data-testid="overlay" />);
		render(
			<CogniteFileViewer
				source={source}
				zoom={2}
				panOffset={{ x: 5, y: 6 }}
				rotation={90}
				width={300}
				renderOverlay={renderOverlay}
			/>
		);

		loadImage(await findHiddenImage(), 600, 300);

		await screen.findByTestId("overlay");
		expect(renderOverlay).toHaveBeenLastCalledWith({
			width: 300,
			height: 600,
			originalWidth: 600,
			originalHeight: 300,
			pageNumber: 1,
			rotation: 90,
		});
		expect(document.querySelector("img")).toHaveStyle({ width: "600px" });
	});

	it("reports an HTTP failure with the default or a custom error renderer", async () => {
		resolveAs("image/png");
		stubImageFetch({ ok: false, status: 500 });
		const { unmount } = render(<CogniteFileViewer source={source} />);
		expect(
			await screen.findByText("Failed to load file: HTTP 500")
		).toBeInTheDocument();
		unmount();

		stubImageFetch({ ok: false, status: 404 });
		render(
			<CogniteFileViewer
				source={source}
				renderError={(error) => <div>custom {error.message}</div>}
			/>
		);
		expect(await screen.findByText("custom HTTP 404")).toBeInTheDocument();
	});

	it("wraps a non-Error rejection", async () => {
		resolveAs("image/png");
		vi.stubGlobal("fetch", vi.fn().mockRejectedValue("offline"));
		render(<CogniteFileViewer source={source} />);

		expect(
			await screen.findByText("Failed to load file: offline")
		).toBeInTheDocument();
	});

	it("reports an image that the browser cannot decode", async () => {
		resolveAs("image/png");
		stubImageFetch();
		render(<CogniteFileViewer source={source} />);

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
		render(<CogniteFileViewer source={source} />);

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
		render(<CogniteFileViewer source={source} />);

		expect(
			await screen.findByText("Failed to load file: bad tiff")
		).toBeInTheDocument();
	});

	it("revokes the object URL when the viewer unmounts", async () => {
		resolveAs("image/png");
		stubImageFetch();
		const { unmount } = render(<CogniteFileViewer source={source} />);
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
		render(<CogniteFileViewer source={source} />);

		expect(
			await screen.findByText("Failed to load file: HTTP 403")
		).toBeInTheDocument();
	});

	it("wraps a non-Error rejection and shows loading first", async () => {
		resolveAs("text/plain", "https://files.test/a.txt");
		vi.stubGlobal("fetch", vi.fn().mockRejectedValue("down"));
		render(<CogniteFileViewer source={source} />);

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
			render(<CogniteFileViewer source={source} />);

			expect(
				screen.getByText("Failed to load file: No URL resolved")
			).toBeInTheDocument();
		}
	);

	it("uses the custom error renderer for a missing URL", () => {
		mockResolver.mockReturnValue({
			isLoading: false,
			error: null,
			pdfData: new Uint8Array([1]),
			mimeType: "image/png",
		});
		render(
			<CogniteFileViewer
				source={source}
				renderError={(error) => <div>custom {error.message}</div>}
			/>
		);

		expect(screen.getByText("custom No URL resolved")).toBeInTheDocument();
	});

	it("renders a PDF from bytes alone, and the unsupported notice without a mime type", async () => {
		mockResolver.mockReturnValue({
			isLoading: false,
			error: null,
			pdfData: new Uint8Array([1]),
			mimeType: "application/pdf",
		});
		const { unmount } = render(<CogniteFileViewer source={source} />);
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
		render(<CogniteFileViewer source={source} />);
		expect(screen.getByText("Unsupported file type")).toBeInTheDocument();
	});
});
