import { render, screen, waitFor } from "@testing-library/react";
import { useEffect, useState } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { PdfRenderer } from "./PdfRenderer";

// Mock react-pdf
vi.mock("react-pdf", () => {
	return {
		pdfjs: {
			GlobalWorkerOptions: {
				workerSrc: "",
			},
		},
		Document: ({
			children,
			onLoadSuccess,
			file,
			loading,
		}: {
			children?: React.ReactNode;
			onLoadSuccess?: (info: { numPages: number }) => void;
			file?: unknown;
			loading?: React.ReactNode;
		}) => {
			const [isLoaded, setIsLoaded] = useState(false);
			useEffect(() => {
				const timer = setTimeout(() => {
					onLoadSuccess?.({ numPages: 10 });
					setIsLoaded(true);
				}, 0);
				return () => clearTimeout(timer);
			}, [onLoadSuccess]);

			return (
				<div
					data-testid="mock-pdf-document"
					data-file={typeof file === "string" ? file : "bytes"}
				>
					{!isLoaded && loading}
					{children}
				</div>
			);
		},
		Page: ({
			pageNumber,
			width,
			scale,
			rotate,
		}: {
			pageNumber: number;
			width?: number;
			scale?: number;
			rotate?: number;
		}) => (
			<div
				data-testid="mock-pdf-page"
				data-page={pageNumber}
				data-width={width}
				data-scale={scale}
				data-rotate={rotate}
			/>
		),
	};
});

// Mock hooks
vi.mock("./useViewport", () => ({
	useViewport: vi.fn(() => ({
		currentZoom: 1.2,
		effectivePan: { x: 5, y: 15 },
		containerDims: { width: 1024, height: 768 },
		viewportRef: () => {},
		cursor: "grab",
		handleZoomChange: vi.fn(),
		handlePanChange: vi.fn(),
	})),
	computeBaseWidth: vi.fn(() => 750),
}));

// Stub CDF annotation queries because PdfRenderer calls useDocumentAnnotations directly.
vi.mock("./useDocumentAnnotations", () => ({
	useDocumentAnnotations: vi.fn(() => ({
		annotations: [
			{
				id: "ann-1",
				x: 0.1,
				y: 0.2,
				width: 0.3,
				height: 0.4,
				page: 1,
				resourceType: "asset",
				linkedResource: { space: "test-space", externalId: "pump-1" },
				text: "PUMP-001",
				annotationType: "diagrams.AssetLink",
			},
		],
		isLoading: false,
		error: null,
	})),
}));

// Mock ResizeObserver globally
class MockResizeObserver implements ResizeObserver {
	private callback: ResizeObserverCallback;

	constructor(callback: ResizeObserverCallback) {
		this.callback = callback;
	}

	observe(element: Element) {
		setTimeout(() => {
			this.callback(
				[
					{
						target: element,
						contentRect: {
							width: 800,
							height: 600,
							top: 0,
							left: 0,
							right: 800,
							bottom: 600,
							x: 0,
							y: 0,
							toJSON: () => {},
						},
						borderBoxSize: [],
						contentBoxSize: [],
						devicePixelContentBoxSize: [],
					},
				],
				this
			);
		}, 0);
	}

	unobserve() {}
	disconnect() {}
}

const defaultFallbacks = {
	renderLoading: () => <div data-testid="pdf-loader">Loading PDF...</div>,
	renderError: (error: Error) => (
		<div data-testid="pdf-error">{error.message}</div>
	),
};

describe(PdfRenderer.name, () => {
	beforeEach(() => {
		vi.clearAllMocks();
		vi.stubGlobal("ResizeObserver", MockResizeObserver);
		vi.spyOn(
			window.HTMLDivElement.prototype,
			"clientWidth",
			"get"
		).mockReturnValue(800);
		vi.spyOn(
			window.HTMLDivElement.prototype,
			"clientHeight",
			"get"
		).mockReturnValue(600);
	});

	afterEach(() => {
		vi.unstubAllGlobals();
		vi.restoreAllMocks();
	});

	it("renders loading view initially", () => {
		render(
			<PdfRenderer url="https://cdf.test/file.pdf" {...defaultFallbacks} />
		);
		expect(screen.getByTestId("pdf-loader")).toBeInTheDocument();
	});

	it("renders Document and Page with correct parameters after success", async () => {
		const handleDocumentLoad = vi.fn();
		render(
			<PdfRenderer
				url="https://cdf.test/file.pdf"
				onDocumentLoad={handleDocumentLoad}
				page={2}
				{...defaultFallbacks}
			/>
		);

		await waitFor(() => {
			expect(screen.getByTestId("mock-pdf-document")).toBeInTheDocument();
		});

		const page = screen.getByTestId("mock-pdf-page");
		expect(page).toBeInTheDocument();
		expect(page).toHaveAttribute("data-page", "2");
		expect(page).toHaveAttribute("data-width", "750");
		expect(page).toHaveAttribute("data-scale", "1.2");
		expect(page).toHaveAttribute("data-rotate", "0");

		expect(handleDocumentLoad).toHaveBeenCalledWith({ numPages: 10 });
	});

	it("renders annotations overlay if showAnnotations and instanceId are present", async () => {
		render(
			<PdfRenderer
				url="https://cdf.test/file.pdf"
				instanceId={{ space: "assets", externalId: "pump-01" }}
				showAnnotations={true}
				{...defaultFallbacks}
			/>
		);

		await waitFor(() => {
			expect(screen.getByTestId("mock-pdf-page")).toBeInTheDocument();
		});

		const annotationButton = await screen.findByRole("button", {
			name: "PUMP-001",
		});
		expect(annotationButton).toBeInTheDocument();
	});

	it("does not render annotations overlay if showAnnotations is false", async () => {
		render(
			<PdfRenderer
				url="https://cdf.test/file.pdf"
				instanceId={{ space: "assets", externalId: "pump-01" }}
				showAnnotations={false}
				{...defaultFallbacks}
			/>
		);

		await waitFor(() => {
			expect(screen.getByTestId("mock-pdf-page")).toBeInTheDocument();
		});

		expect(
			screen.queryByRole("button", { name: "PUMP-001" })
		).not.toBeInTheDocument();
	});
});
