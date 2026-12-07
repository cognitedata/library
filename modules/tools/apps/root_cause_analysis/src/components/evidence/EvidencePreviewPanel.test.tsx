import { fireEvent, render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { useEvidencePreview } from "@/hooks/useEvidencePreview";
import { getEvidencePreviewFusionUrl } from "@/utils/evidenceFusionUrl";
import { EvidencePreviewPanel } from "./EvidencePreviewPanel";

// Isolates panel unit test from evidence preview fetching hook
vi.mock("@/hooks/useEvidencePreview", () => ({
	useEvidencePreview: vi.fn(),
}));

const mockStartResize = vi.fn();
const mockResizeBy = vi.fn();
const mockUseResizablePanel = vi.fn(() => ({
	width: 420,
	isResizing: false,
	resizeRef: { current: null },
	startResize: mockStartResize,
	resizeBy: mockResizeBy,
}));

// Stubs panel resize hook for deterministic layout in happy-dom
vi.mock("@/hooks/useResizablePanel", () => ({
	useResizablePanel: () => mockUseResizablePanel(),
}));

// Stubs child preview content component to isolate panel unit test
vi.mock("@/components/evidence/EvidencePreviewContent", () => ({
	EvidencePreviewContent: () => <div>Preview body</div>,
}));

// Module-level helper boundary; provides deterministic Fusion URLs in unit test
vi.mock("@/utils/evidenceFusionUrl", () => ({
	getEvidencePreviewFusionUrl: vi.fn(() => "https://fusion.test/dms-file"),
}));

const mockUseEvidencePreview = vi.mocked(useEvidencePreview);

describe(EvidencePreviewPanel.name, () => {
	beforeEach(() => {
		vi.mocked(getEvidencePreviewFusionUrl).mockReturnValue(
			"https://fusion.test/dms-file"
		);
	});

	it("shows Open in Cognite Fusion link when preview is open", () => {
		mockUseEvidencePreview.mockReturnValue({
			preview: {
				kind: "file",
				ref: { space: "cdf_cdm", externalId: "file-1", name: "Manual" },
			},
			closePreview: vi.fn(),
			openPreview: vi.fn(),
			togglePreview: vi.fn(),
			isPreviewOpen: vi.fn(),
		});

		render(<EvidencePreviewPanel />);

		expect(
			screen.getByRole("link", { name: /open in cognite fusion/i })
		).toHaveAttribute("href", "https://fusion.test/dms-file");
	});

	it("hides the Open in Cognite Fusion link when no Fusion URL can be built", () => {
		vi.mocked(getEvidencePreviewFusionUrl).mockReturnValue(null);
		mockUseEvidencePreview.mockReturnValue({
			preview: {
				kind: "file",
				ref: { space: "cdf_cdm", externalId: "file-1", name: "Manual" },
			},
			closePreview: vi.fn(),
			openPreview: vi.fn(),
			togglePreview: vi.fn(),
			isPreviewOpen: vi.fn(),
		});

		render(<EvidencePreviewPanel />);

		expect(
			screen.queryByRole("link", { name: /open in cognite fusion/i })
		).not.toBeInTheDocument();
	});

	it("applies resizing styles and wires resize handle", () => {
		mockUseResizablePanel.mockReturnValue({
			width: 500,
			isResizing: true,
			resizeRef: { current: null },
			startResize: mockStartResize,
			resizeBy: mockResizeBy,
		});
		mockUseEvidencePreview.mockReturnValue({
			preview: {
				kind: "file",
				ref: { space: "cdf_cdm", externalId: "file-1", name: "Manual" },
			},
			closePreview: vi.fn(),
			openPreview: vi.fn(),
			togglePreview: vi.fn(),
			isPreviewOpen: vi.fn(),
		});

		render(<EvidencePreviewPanel />);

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

	it("renders nothing when preview is closed", () => {
		mockUseEvidencePreview.mockReturnValue({
			preview: null,
			closePreview: vi.fn(),
			openPreview: vi.fn(),
			togglePreview: vi.fn(),
			isPreviewOpen: vi.fn(),
		});

		const { container } = render(<EvidencePreviewPanel />);
		expect(container).toBeEmptyDOMElement();
	});
});

describe("InstanceEvidencePreview, RelatedAssetEvidencePreview, and fetchInstancePreviewDetails", () => {
	it("renders loading, error, fallback unavailable, and loaded states for instance and related-asset previews", async () => {
		const { InstanceEvidencePreview } = await import(
			"./InstanceEvidencePreview"
		);
		const { RelatedAssetEvidencePreview } = await import(
			"./RelatedAssetEvidencePreview"
		);
		const previewHook = await import("@/hooks/useInstancePreviewDetails");
		const relatedHook = await import("@/hooks/useRelatedInstanceDetails");

		const instanceSpy = vi.spyOn(previewHook, "useInstancePreviewDetails");
		instanceSpy.mockReturnValueOnce({
			data: undefined,
			isLoading: true,
			error: null,
		} as never);
		const { rerender } = render(
			<InstanceEvidencePreview
				instance={{ space: "cdf_idm", externalId: "n-1" }}
				kind="notification"
			/>
		);
		expect(screen.getByText(/loading.*details/i)).toBeInTheDocument();

		instanceSpy.mockReturnValueOnce({
			data: undefined,
			isLoading: false,
			error: new Error("Notification fetch failed"),
		} as never);
		rerender(
			<InstanceEvidencePreview
				instance={{ space: "cdf_idm", externalId: "n-1" }}
				kind="notification"
			/>
		);
		expect(screen.getByText("Notification fetch failed")).toBeInTheDocument();

		instanceSpy.mockReturnValueOnce({
			data: undefined,
			isLoading: false,
			error: null,
		} as never);
		rerender(
			<InstanceEvidencePreview
				instance={{ space: "cdf_idm", externalId: "n-1" }}
				kind="notification"
			/>
		);
		expect(screen.getByText(/details unavailable/i)).toBeInTheDocument();

		instanceSpy.mockReturnValueOnce({
			data: {
				space: "cdf_idm",
				externalId: "n-1",
				name: "Valve alarm",
				description: "High pressure",
				properties: { startTime: "2026-07-01T12:00:00Z" },
			},
			isLoading: false,
			error: null,
		} as never);
		rerender(
			<InstanceEvidencePreview
				instance={{ space: "cdf_idm", externalId: "n-1" }}
				kind="notification"
			/>
		);
		expect(screen.getByText("2026-07-01T12:00:00Z")).toBeInTheDocument();

		const relatedSpy = vi.spyOn(relatedHook, "useRelatedInstanceDetails");
		relatedSpy.mockReturnValueOnce({
			data: undefined,
			isLoading: true,
			error: null,
		} as never);
		const { rerender: rerenderRelated } = render(
			<RelatedAssetEvidencePreview
				asset={{ space: "cdf_cdm", externalId: "eq-1", type: "equipment" }}
			/>
		);
		expect(screen.getByText(/loading equipment details/i)).toBeInTheDocument();

		relatedSpy.mockReturnValueOnce({
			data: undefined,
			isLoading: false,
			error: new Error("Equipment unavailable"),
		} as never);
		rerenderRelated(
			<RelatedAssetEvidencePreview
				asset={{ space: "cdf_cdm", externalId: "eq-1", type: "equipment" }}
			/>
		);
		expect(screen.getByText("Equipment unavailable")).toBeInTheDocument();

		relatedSpy.mockReturnValueOnce({
			data: undefined,
			isLoading: false,
			error: null,
		} as never);
		rerenderRelated(
			<RelatedAssetEvidencePreview
				asset={{ space: "cdf_cdm", externalId: "eq-1", type: "equipment" }}
			/>
		);
		expect(
			screen.getByText("Equipment details unavailable.")
		).toBeInTheDocument();

		relatedSpy.mockReturnValueOnce({
			data: {
				space: "cdf_cdm",
				externalId: "eq-1",
				name: "Pump P-101",
				description: "",
				properties: { serialNumber: "SN-99" },
			},
			isLoading: false,
			error: null,
		} as never);
		rerenderRelated(
			<RelatedAssetEvidencePreview
				asset={{ space: "cdf_cdm", externalId: "eq-1", type: "equipment" }}
			/>
		);
		expect(screen.getByText("SN-99")).toBeInTheDocument();

		instanceSpy.mockRestore();
		relatedSpy.mockRestore();
	});

	it("throws descriptive not-found errors in fetchInstancePreviewDetails", async () => {
		const { fetchInstancePreviewDetails } = await import(
			"@/services/fetchInstancePreviewDetails"
		);
		const emptySdk = {
			instances: { retrieve: vi.fn().mockResolvedValue({ items: [] }) },
		} as never;

		await expect(
			fetchInstancePreviewDetails(
				emptySdk,
				{ space: "sp", externalId: "n-404" },
				"notification"
			)
		).rejects.toThrow("Notification not found: sp/n-404");

		await expect(
			fetchInstancePreviewDetails(
				emptySdk,
				{ space: "sp", externalId: "wo-404" },
				"workOrder"
			)
		).rejects.toThrow("Work order not found: sp/wo-404");

		await expect(
			fetchInstancePreviewDetails(
				emptySdk,
				{ space: "sp", externalId: "ts-404" },
				"timeSeries"
			)
		).rejects.toThrow("timeSeries not found: sp/ts-404");
	});
});
