import { describe, expect, it, vi } from "vitest";
import type { RcaDataCatalog } from "@/services/rcaDataCatalog";
import { populateRcaCanvasFromReport } from "./populateRcaCanvas";

const mockGeneratePlan = vi.fn();
const mockSelectTimeSeries = vi.fn();
const mockResolveLayoutPlan = vi.fn();
const mockLayoutSlots = vi.fn();
const mockMaxBottom = vi.fn();
const mockNotificationTimeline = vi.fn();
const mockLimsSection = vi.fn();
const mockStartingPointSection = vi.fn();
const mockPrimarySection = vi.fn();
const mockAppendPlaced = vi.fn();

// Module-level service boundary; isolates canvas population from LLM layout calls
vi.mock("@/services/rcaCanvasLayoutLLM", () => ({
	generateRcaCanvasLayoutPlan: (...args: unknown[]) =>
		mockGeneratePlan(...args),
}));

// Module-level service boundary; isolates canvas population from LLM time series selection
vi.mock("@/services/rcaCanvasTimeSeriesSelectionLLM", () => ({
	selectSupplementaryTimeSeries: (...args: unknown[]) =>
		mockSelectTimeSeries(...args),
}));

// Module-level service boundary; function under test imports layout resolver directly
vi.mock("@/services/rcaCanvasLayoutResolver", () => ({
	resolveLayoutPlan: (...args: unknown[]) => mockResolveLayoutPlan(...args),
}));

// Module-level service boundary; function under test imports layout geometry directly
vi.mock("@/services/rcaCanvasLayoutGeometry", () => ({
	layoutRcaCanvasSlots: (...args: unknown[]) => mockLayoutSlots(...args),
	maxBottomOfItems: (...args: unknown[]) => mockMaxBottom(...args),
	SECTION_GAP: 10,
}));

// Module-level service boundary; function under test imports starting point section directly
vi.mock("@/services/rcaCanvasStartingPointSection", () => ({
	buildStartingPointSection: (...args: unknown[]) =>
		mockStartingPointSection(...args),
}));

// Module-level service boundary; function under test imports notification timeline directly
vi.mock("@/services/rcaCanvasNotificationTimeline", () => ({
	buildNotificationTimelineSection: (...args: unknown[]) =>
		mockNotificationTimeline(...args),
}));

// Module-level service boundary; function under test imports LIMS section directly
vi.mock("@/services/rcaCanvasLimsSection", () => ({
	buildLimsResultsSection: (...args: unknown[]) => mockLimsSection(...args),
}));

// Module-level service boundary; function under test imports primary section directly
vi.mock("@/services/rcaCanvasPrimarySection", () => ({
	buildPrimaryAssetSection: (...args: unknown[]) => mockPrimarySection(...args),
}));

// Module-level boundary; isolates canvas population from canvas-builder API calls
vi.mock("@/canvas-builder", () => ({
	getCanvasConfig: () => ({ canvasInstanceContainerId: "instances" }),
	appendPlacedCanvasItems: (...args: unknown[]) => mockAppendPlaced(...args),
}));

function minimalCatalog(): RcaDataCatalog {
	return {
		primaryAsset: { space: "cdf_cdm", externalId: "pump-1" },
		assetsAndEquipment: [],
		equipmentTagLinks: [],
		timeSeries: [{ space: "sp", externalId: "ts-1" }],
		files: [],
		workOrders: [],
		notifications: [],
		incidents: [],
		limsSamplePoints: [],
		limsResults: [],
	};
}

describe(populateRcaCanvasFromReport.name, () => {
	it("orchestrates layout, sections, and canvas append", async () => {
		mockGeneratePlan.mockResolvedValue({
			rcas: [
				{
					groupNumber: 1,
					title: "RCA 1",
					steps: [{ stepNumber: 1, question: "Q", answer: "A", fdmRefs: [] }],
				},
			],
		});
		mockSelectTimeSeries.mockResolvedValue({
			timeSeries: [{ space: "sp", externalId: "ts-1" }],
			warnings: ["selection warning"],
		});
		mockResolveLayoutPlan.mockReturnValue({
			slots: [{ id: "slot-1" }],
			warnings: ["layout warning"],
		});
		mockLayoutSlots.mockReturnValue([
			{ type: "fdmInstance", instanceExternalId: "rca-item" },
		]);
		mockMaxBottom.mockReturnValue(200);
		mockStartingPointSection.mockReturnValue({
			items: [{ type: "fdmInstance", instanceExternalId: "starting-asset" }],
			sectionHeight: 50,
		});
		mockNotificationTimeline.mockReturnValue({
			items: [{ type: "sticky" }],
			sectionHeight: 40,
		});
		mockLimsSection.mockReturnValue({ items: [], sectionHeight: 0 });
		mockPrimarySection.mockReturnValue({
			items: [{ type: "fdmInstance", instanceExternalId: "primary" }],
		});
		mockAppendPlaced.mockResolvedValue({ nodesWritten: 3, itemsRequested: 3 });

		const result = await populateRcaCanvasFromReport(
			{} as never,
			"proj",
			"canvas-1",
			{
				rcaText: "# Report",
				catalog: minimalCatalog(),
				startingPoint: { problemDescription: "High vibration" },
			}
		);

		expect(mockGeneratePlan).toHaveBeenCalled();
		expect(mockSelectTimeSeries).toHaveBeenCalled();
		expect(mockStartingPointSection).toHaveBeenCalledWith(
			expect.anything(),
			{ problemDescription: "High vibration" },
			0
		);
		expect(mockLayoutSlots).toHaveBeenCalledWith(expect.anything(), 60);
		expect(mockAppendPlaced).toHaveBeenCalledWith(
			expect.anything(),
			expect.anything(),
			"canvas-1",
			expect.arrayContaining([
				expect.objectContaining({ instanceExternalId: "starting-asset" }),
				expect.objectContaining({ instanceExternalId: "rca-item" }),
				expect.objectContaining({ type: "sticky" }),
				expect.objectContaining({ instanceExternalId: "primary" }),
			])
		);
		expect(result).toEqual({
			itemsPlaced: 3,
			nodesWritten: 3,
			warnings: [
				"layout warning",
				"selection warning",
				"Notification timeline was not added: no notifications are in the current investigation evidence (check the Notifications tab on Data Retrieval before exporting).",
			],
		});
	});

	it("reports progress callbacks during population", async () => {
		const onProgress = vi.fn();
		mockGeneratePlan.mockResolvedValue({
			rcas: [
				{
					groupNumber: 1,
					title: "RCA 1",
					steps: [{ stepNumber: 1, question: "Q", answer: "A", fdmRefs: [] }],
				},
			],
		});
		mockSelectTimeSeries.mockResolvedValue({
			timeSeries: [{ space: "sp", externalId: "ts-1" }],
			warnings: [],
		});
		mockResolveLayoutPlan.mockReturnValue({
			slots: [{ id: "slot-1" }],
			warnings: [],
		});
		mockLayoutSlots.mockReturnValue([
			{ type: "fdmInstance", instanceExternalId: "rca-item" },
		]);
		mockMaxBottom.mockReturnValue(200);
		mockStartingPointSection.mockReturnValue({ items: [], sectionHeight: 0 });
		mockNotificationTimeline.mockReturnValue({ items: [], sectionHeight: 0 });
		mockLimsSection.mockReturnValue({ items: [], sectionHeight: 0 });
		mockPrimarySection.mockReturnValue({
			items: [{ type: "fdmInstance", instanceExternalId: "primary" }],
		});
		mockAppendPlaced.mockResolvedValue({ nodesWritten: 1, itemsRequested: 1 });

		await populateRcaCanvasFromReport({} as never, "proj", "canvas-1", {
			rcaText: "# Report",
			catalog: minimalCatalog(),
			onProgress,
		});

		expect(onProgress).toHaveBeenCalledWith(
			expect.objectContaining({
				message: "Analyzing RCA layout and selecting evidence…",
			})
		);
		expect(onProgress).toHaveBeenCalledWith(
			expect.objectContaining({
				message: "Writing items to canvas…",
			})
		);
	});

	it("advances layout when LIMS section has height", async () => {
		mockGeneratePlan.mockResolvedValue({
			rcas: [
				{
					groupNumber: 1,
					title: "RCA 1",
					steps: [{ stepNumber: 1, question: "Q", answer: "A", fdmRefs: [] }],
				},
			],
		});
		mockSelectTimeSeries.mockResolvedValue({
			timeSeries: [{ space: "sp", externalId: "ts-1" }],
			warnings: [],
		});
		mockResolveLayoutPlan.mockReturnValue({
			slots: [{ id: "slot-1" }],
			warnings: [],
		});
		mockLayoutSlots.mockReturnValue([
			{ type: "fdmInstance", instanceExternalId: "rca-item" },
		]);
		mockMaxBottom.mockReturnValue(200);
		mockStartingPointSection.mockReturnValue({ items: [], sectionHeight: 0 });
		mockNotificationTimeline.mockReturnValue({ items: [], sectionHeight: 0 });
		mockLimsSection.mockReturnValue({
			items: [{ type: "fdmInstance", instanceExternalId: "lims-item" }],
			sectionHeight: 30,
		});
		mockPrimarySection.mockReturnValue({
			items: [{ type: "fdmInstance", instanceExternalId: "primary" }],
		});
		mockAppendPlaced.mockResolvedValue({ nodesWritten: 2, itemsRequested: 2 });

		await populateRcaCanvasFromReport({} as never, "proj", "canvas-1", {
			rcaText: "# Report",
			catalog: minimalCatalog(),
		});

		expect(mockLimsSection).toHaveBeenCalled();
		expect(mockPrimarySection).toHaveBeenCalled();
	});
});
