import { fireEvent, render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
	type EvidencePreviewTarget,
	useEvidencePreview,
} from "@/hooks/useEvidencePreview";
import { getEvidencePreviewFusionUrl } from "@/utils/fusionUrl";
import { EvidencePreviewPanel } from "./EvidencePreviewPanel";

// Isolates panel unit test from evidence preview fetching hook
vi.mock("@/hooks/useEvidencePreview", () => ({
	useEvidencePreview: vi.fn(),
}));

const mockStartResize = vi.fn();
const mockResizeBy = vi.fn();
const mockUseResizablePanel = vi.fn((_options?: unknown) => ({
	width: 420,
	isResizing: false,
	resizeRef: { current: null },
	startResize: mockStartResize,
	resizeBy: mockResizeBy,
}));

// Stubs panel resize hook for deterministic layout in happy-dom
vi.mock("@/hooks/useResizablePanel", () => ({
	useResizablePanel: (options: unknown) => mockUseResizablePanel(options),
}));

// Stubs child preview content component to isolate panel unit test
vi.mock("@/components/evidence/EvidencePreviewContent", () => ({
	EvidencePreviewContent: ({ preview }: { preview: EvidencePreviewTarget }) => (
		<div data-testid="preview-content">{preview.ref.externalId}</div>
	),
}));

// Module-level helper boundary; provides deterministic Fusion URLs in unit test
vi.mock("@/utils/fusionUrl", () => ({
	getEvidencePreviewFusionUrl: vi.fn(() => "https://fusion.test/dms-file"),
}));

const mockUseEvidencePreview = vi.mocked(useEvidencePreview);

function setPreview(
	preview: EvidencePreviewTarget | null,
	closePreview = vi.fn()
) {
	mockUseEvidencePreview.mockReturnValue({
		preview,
		closePreview,
		openPreview: vi.fn(),
		togglePreview: vi.fn(),
		isPreviewOpen: vi.fn(),
	});
	return closePreview;
}

describe(EvidencePreviewPanel.name, () => {
	beforeEach(() => {
		vi.clearAllMocks();
		vi.mocked(getEvidencePreviewFusionUrl).mockReturnValue(
			"https://fusion.test/dms-file"
		);
		mockUseResizablePanel.mockReturnValue({
			width: 420,
			isResizing: false,
			resizeRef: { current: null },
			startResize: mockStartResize,
			resizeBy: mockResizeBy,
		});
	});

	it("renders nothing when preview is closed", () => {
		setPreview(null);

		const { container } = render(<EvidencePreviewPanel />);
		expect(container).toBeEmptyDOMElement();
	});

	it("renders title, metadata, description, Fusion link, and preview content", () => {
		setPreview({
			kind: "file",
			ref: {
				space: "cdf_cdm",
				externalId: "file-42",
				name: "Pump Inspection Report",
				description: "  Annual vibration inspection summary  ",
			},
		});

		render(<EvidencePreviewPanel />);

		expect(screen.getByText("Pump Inspection Report")).toBeInTheDocument();
		expect(screen.getByText("file · cdf_cdm:file-42")).toBeInTheDocument();
		expect(
			screen.getByText("Annual vibration inspection summary")
		).toBeInTheDocument();
		expect(
			screen.getByRole("link", { name: /open in cognite fusion/i })
		).toHaveAttribute("href", "https://fusion.test/dms-file");
		expect(screen.getByTestId("preview-content")).toHaveTextContent("file-42");
	});

	it("hides description when it matches the title or is blank", () => {
		setPreview({
			kind: "notification",
			ref: {
				space: "cdf_cdm",
				externalId: "notif-1",
				name: "Bearing Overheat",
				description: "Bearing Overheat",
			},
		});

		const { rerender } = render(<EvidencePreviewPanel />);
		expect(screen.getAllByText("Bearing Overheat")).toHaveLength(1);

		setPreview({
			kind: "notification",
			ref: {
				space: "cdf_cdm",
				externalId: "notif-2",
				name: "Seal Leak",
				description: "   ",
			},
		});

		rerender(<EvidencePreviewPanel />);
		expect(screen.getByText("Seal Leak")).toBeInTheDocument();
		expect(
			screen.getByText("notification · cdf_cdm:notif-2")
		).toBeInTheDocument();
	});

	it("hides the Open in Cognite Fusion link when no Fusion URL can be built", () => {
		vi.mocked(getEvidencePreviewFusionUrl).mockReturnValue(null);
		setPreview({
			kind: "file",
			ref: { space: "cdf_cdm", externalId: "file-1", name: "Manual" },
		});

		render(<EvidencePreviewPanel />);

		expect(
			screen.queryByRole("link", { name: /open in cognite fusion/i })
		).not.toBeInTheDocument();
	});

	it("invokes onClose or closePreview when the close button is clicked", () => {
		const closePreview = setPreview({
			kind: "file",
			ref: { space: "cdf_cdm", externalId: "file-1", name: "Manual" },
		});
		const onClose = vi.fn();

		const { rerender } = render(<EvidencePreviewPanel onClose={onClose} />);
		fireEvent.click(screen.getByRole("button", { name: "Close preview" }));
		expect(onClose).toHaveBeenCalledTimes(1);

		rerender(<EvidencePreviewPanel />);
		fireEvent.click(screen.getByRole("button", { name: "Close preview" }));
		expect(closePreview).toHaveBeenCalledTimes(1);
	});

	it("applies resizing styles, forwards resize options, and wires resize handle", () => {
		mockUseResizablePanel.mockReturnValue({
			width: 500,
			isResizing: true,
			resizeRef: { current: null },
			startResize: mockStartResize,
			resizeBy: mockResizeBy,
		});
		setPreview({
			kind: "file",
			ref: { space: "cdf_cdm", externalId: "file-1", name: "Manual" },
		});

		render(
			<EvidencePreviewPanel
				minWidth={280}
				maxWidth={560}
				defaultWidth={360}
				storageKey="custom-key"
			/>
		);

		expect(mockUseResizablePanel).toHaveBeenCalledWith({
			minWidth: 280,
			maxWidth: 560,
			defaultWidth: 360,
			storageKey: "custom-key",
			resizeFrom: "left",
		});

		const panel = screen.getByLabelText("Evidence preview");
		expect(panel).toHaveStyle({ width: "500px" });
		expect(panel.querySelector(".bg-primary\\/40")).toBeInTheDocument();

		const handle = screen.getByRole("button", {
			name: "Resize evidence preview",
		});
		fireEvent.mouseDown(handle);
		expect(mockStartResize).toHaveBeenCalled();
		fireEvent.keyDown(handle, { key: "ArrowLeft" });
		expect(mockResizeBy).toHaveBeenCalledWith(16);
	});

	it("uses flex overflow-hidden layout for file previews and overflow-y-auto for non-file previews", () => {
		setPreview({
			kind: "file",
			ref: { space: "cdf_cdm", externalId: "file-1", name: "Manual" },
		});

		const { rerender } = render(<EvidencePreviewPanel />);
		const panel = screen.getByLabelText("Evidence preview");
		const body = panel.lastElementChild;
		expect(body).toHaveClass("flex", "flex-col", "overflow-hidden");
		expect(body).not.toHaveClass("overflow-y-auto");

		setPreview({
			kind: "notification",
			ref: { space: "cdf_cdm", externalId: "notif-1", name: "Alert" },
		});

		rerender(<EvidencePreviewPanel />);
		expect(body).toHaveClass("overflow-y-auto");
		expect(body).not.toHaveClass("overflow-hidden");
	});
});
