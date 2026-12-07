import { useCogniteSdk } from "@cognite/app-sdk/react";
import { fireEvent, render, screen } from "@testing-library/react";
import type { ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { clearAllFileCache } from "@/cognite-file-viewer";
import type { InstanceRef } from "@/services/dataRetrievalTypes";
import { FileEvidencePreview } from "./FileEvidencePreview";

interface MockViewerProps {
	source: { type: "instanceId"; space: string; externalId: string };
	client: ReturnType<typeof useCogniteSdk>;
	page: number;
	onPageChange: (page: number) => void;
	onDocumentLoad: (info: { numPages: number }) => void;
	zoom: number;
	onZoomChange: (zoom: number) => void;
	minZoom: number;
	maxZoom: number;
	fitMode: string;
	renderLoading: () => ReactNode;
	renderError: (error: Error) => ReactNode;
	renderUnsupported: (mimeType?: string) => ReactNode;
}

let latestViewerProps: MockViewerProps | null = null;

// Isolates preview component from CDF app SDK context
vi.mock("@cognite/app-sdk/react", () => ({
	useCogniteSdk: vi.fn(),
}));

// Stubs PDF/file viewer canvas and cache side effects in happy-dom
vi.mock("@/cognite-file-viewer", () => ({
	clearAllFileCache: vi.fn(),
	CogniteFileViewer: (props: MockViewerProps) => {
		latestViewerProps = props;
		return (
			<div
				data-testid="mock-file-viewer"
				data-page={props.page}
				data-zoom={props.zoom}
				data-source={`${props.source.space}:${props.source.externalId}`}
			>
				<button
					type="button"
					onClick={() => props.onDocumentLoad({ numPages: 3 })}
				>
					Simulate load
				</button>
			</div>
		);
	},
}));

const mockUseCogniteSdk = vi.mocked(useCogniteSdk);
const mockClearAllFileCache = vi.mocked(clearAllFileCache);
const fakeSdk = {} as NonNullable<ReturnType<typeof useCogniteSdk>>;

const fileA: InstanceRef = {
	space: "cdf_cdm",
	externalId: "file-a",
	name: "Pump Manual.pdf",
};

const fileB: InstanceRef = {
	space: "cdf_cdm",
	externalId: "file-b",
	name: "Valve Spec.pdf",
};

describe(FileEvidencePreview.name, () => {
	beforeEach(() => {
		latestViewerProps = null;
		mockClearAllFileCache.mockClear();
		mockUseCogniteSdk.mockReturnValue(fakeSdk);
	});

	it("renders a loading state when the Cognite SDK is not ready", () => {
		mockUseCogniteSdk.mockReturnValue(undefined as never);

		render(<FileEvidencePreview file={fileA} />);

		expect(screen.getByText("Loading file preview…")).toBeInTheDocument();
		expect(screen.queryByTestId("mock-file-viewer")).not.toBeInTheDocument();
	});

	it("renders CogniteFileViewer and hides footer controls until document loads", () => {
		render(<FileEvidencePreview file={fileA} />);

		const viewer = screen.getByTestId("mock-file-viewer");
		expect(viewer).toHaveAttribute("data-source", "cdf_cdm:file-a");
		expect(viewer).toHaveAttribute("data-page", "1");
		expect(viewer).toHaveAttribute("data-zoom", "1");
		expect(
			screen.queryByRole("button", { name: "Previous" })
		).not.toBeInTheDocument();
	});

	it("supports pagination controls after document load and enforces bounds", () => {
		render(<FileEvidencePreview file={fileA} />);

		fireEvent.click(screen.getByRole("button", { name: "Simulate load" }));

		const prevButton = screen.getByRole("button", { name: "Previous" });
		const nextButton = screen.getByRole("button", { name: "Next" });

		expect(screen.getByText("1 / 3")).toBeInTheDocument();
		expect(prevButton).toBeDisabled();
		expect(nextButton).toBeEnabled();

		fireEvent.click(nextButton);
		expect(screen.getByText("2 / 3")).toBeInTheDocument();
		expect(prevButton).toBeEnabled();

		fireEvent.click(nextButton);
		expect(screen.getByText("3 / 3")).toBeInTheDocument();
		expect(nextButton).toBeDisabled();

		fireEvent.click(prevButton);
		expect(screen.getByText("2 / 3")).toBeInTheDocument();
	});

	it("supports zoom in, zoom out, and reset controls within min/max bounds", () => {
		render(<FileEvidencePreview file={fileA} />);
		fireEvent.click(screen.getByRole("button", { name: "Simulate load" }));

		const zoomOutButton = screen.getByRole("button", { name: "Zoom out" });
		const zoomInButton = screen.getByRole("button", { name: "Zoom in" });
		const resetButton = screen.getByTitle("Reset zoom");

		expect(resetButton).toHaveTextContent("100%");

		fireEvent.click(zoomInButton);
		expect(resetButton).toHaveTextContent("125%");

		fireEvent.click(resetButton);
		expect(resetButton).toHaveTextContent("100%");

		fireEvent.click(zoomOutButton);
		fireEvent.click(zoomOutButton);
		fireEvent.click(zoomOutButton);
		expect(resetButton).toHaveTextContent("25%");
		expect(zoomOutButton).toBeDisabled();

		fireEvent.click(resetButton);
		for (let i = 0; i < 16; i += 1) {
			fireEvent.click(zoomInButton);
		}
		expect(resetButton).toHaveTextContent("500%");
		expect(zoomInButton).toBeDisabled();
	});

	it("clears file cache and resets pagination and zoom when the file changes", () => {
		const { rerender } = render(<FileEvidencePreview file={fileA} />);
		fireEvent.click(screen.getByRole("button", { name: "Simulate load" }));
		fireEvent.click(screen.getByRole("button", { name: "Next" }));
		fireEvent.click(screen.getByRole("button", { name: "Zoom in" }));

		expect(screen.getByText("2 / 3")).toBeInTheDocument();
		expect(screen.getByTitle("Reset zoom")).toHaveTextContent("125%");

		mockClearAllFileCache.mockClear();
		rerender(<FileEvidencePreview file={fileB} />);

		expect(mockClearAllFileCache).toHaveBeenCalledTimes(1);
		expect(
			screen.queryByRole("button", { name: "Previous" })
		).not.toBeInTheDocument();
		expect(screen.getByTestId("mock-file-viewer")).toHaveAttribute(
			"data-page",
			"1"
		);
		expect(screen.getByTestId("mock-file-viewer")).toHaveAttribute(
			"data-zoom",
			"1"
		);
	});

	it("provides loading, error, and unsupported renderers to CogniteFileViewer", () => {
		render(<FileEvidencePreview file={fileA} />);
		expect(latestViewerProps).not.toBeNull();
		if (!latestViewerProps) return;

		const { rerender } = render(<div>{latestViewerProps.renderLoading()}</div>);
		expect(screen.getByText("Loading preview…")).toBeInTheDocument();

		rerender(
			<div>
				{latestViewerProps.renderError(new Error("Corrupt PDF stream"))}
			</div>
		);
		expect(screen.getByText("Corrupt PDF stream")).toBeInTheDocument();

		rerender(
			<div>{latestViewerProps.renderUnsupported("application/zip")}</div>
		);
		expect(
			screen.getByText(
				"Preview not available for this file type (application/zip)."
			)
		).toBeInTheDocument();

		rerender(<div>{latestViewerProps.renderUnsupported()}</div>);
		expect(
			screen.getByText("Preview not available for this file type.")
		).toBeInTheDocument();
	});
});
