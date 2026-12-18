import { describe, expect, it, vi } from "vitest";
import { enrichedToInstanceRef } from "@/services/fetchInstanceDetails";
import type * as NotificationTimelineModule from "@/services/rcaCanvasNotificationTimeline";
import type * as PrimarySectionModule from "@/services/rcaCanvasPrimarySection";
import {
	buildInvestigationRcaCatalog,
	type RcaDataCatalog,
} from "@/services/rcaDataCatalog";
import { populateRcaCanvasFromReport } from "./populateRcaCanvas";

const mockGeneratePlan = vi.fn();
const mockSelectTimeSeries = vi.fn();
const mockResolveLayoutPlan = vi.fn();
const mockLayoutSlots = vi.fn();
const mockMaxBottom = vi.fn();
const mockNotificationTimeline = vi.fn();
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
vi.mock("@/services/rcaCanvasLayoutResolver", async (importOriginal) => {
	const actual =
		await importOriginal<typeof import("@/services/rcaCanvasLayoutResolver")>();
	return {
		...actual,
		resolveLayoutPlan: (...args: unknown[]) => mockResolveLayoutPlan(...args),
	};
});

// Module-level service boundary; function under test imports layout geometry directly
vi.mock("@/services/rcaCanvasLayoutGeometry", async (importOriginal) => {
	const actual =
		await importOriginal<typeof import("@/services/rcaCanvasLayoutGeometry")>();
	return {
		...actual,
		layoutRcaCanvasSlots: (...args: unknown[]) => mockLayoutSlots(...args),
		maxBottomOfItems: (...args: unknown[]) => mockMaxBottom(...args),
		SECTION_GAP: 10,
	};
});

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
		timeSeries: [{ space: "sp", externalId: "ts-1" }],
		files: [],
		workOrders: [],
		notifications: [],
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

	it("places equipment under its FLOC, orders notifications by time, and groups files by category on a production-built catalog", async () => {
		const { buildNotificationTimelineSection } = await vi.importActual<
			typeof NotificationTimelineModule
		>("@/services/rcaCanvasNotificationTimeline");
		const { buildPrimaryAssetSection } = await vi.importActual<
			typeof PrimarySectionModule
		>("@/services/rcaCanvasPrimarySection");

		const catalog = buildInvestigationRcaCatalog(
			{
				space: "sp",
				externalId: "plant",
				name: "Plant",
				path: ["plant"],
			},
			{
				assets: [
					{
						space: "sp",
						externalId: "unit-1",
						type: "asset",
						name: "Unit 1",
						path: ["plant", "unit-1"],
						parentRef: { space: "sp", externalId: "plant" },
					},
					{
						space: "sp",
						externalId: "eq-1",
						type: "equipment",
						name: "Pump",
						path: ["plant", "unit-1", "eq-1"],
						parentRef: { space: "sp", externalId: "unit-1" },
					},
				],
				timeSeries: [
					enrichedToInstanceRef({
						space: "sp",
						externalId: "ts-1",
						name: "Flow",
						linkedAssetRefs: [{ space: "sp", externalId: "eq-1" }],
						properties: {},
					}),
				],
				files: [
					enrichedToInstanceRef({
						space: "sp",
						externalId: "doc-1",
						name: "Pump Manual",
						fileCategory: {
							space: "models",
							externalId: "cat-1",
							name: "Manuals",
						},
						linkedAssetRefs: [{ space: "sp", externalId: "unit-1" }],
						properties: {},
					}),
				],
				workOrders: [],
				notifications: [
					enrichedToInstanceRef({
						space: "sp",
						externalId: "n-a-late",
						name: "Late alarm",
						sourceCreatedTime: "2026-07-02T12:00:00Z",
						properties: {},
					}),
					enrichedToInstanceRef({
						space: "sp",
						externalId: "n-b-early",
						name: "Early alarm",
						sourceCreatedTime: "2026-07-01T12:00:00Z",
						properties: {},
					}),
				],
			}
		);

		const timeline = buildNotificationTimelineSection(catalog, 0);
		const notificationCards = timeline.items
			.filter((item) => item.type === "fdmInstance")
			.sort((a, b) => (a.x ?? 0) - (b.x ?? 0));
		expect(notificationCards.map((item) => item.instanceExternalId)).toEqual([
			"n-b-early",
			"n-a-late",
		]);

		const primary = buildPrimaryAssetSection(catalog, 0);
		const primaryExternalIds = primary.items
			.filter((item) => item.type === "fdmInstance")
			.map((item) => item.instanceExternalId);
		expect(primaryExternalIds).toContain("eq-1");
		expect(primaryExternalIds).toContain("ts-1");
		expect(primaryExternalIds).toContain("doc-1");

		const stickyTexts = primary.items
			.map((item) => item.properties?.text)
			.filter((text): text is string => typeof text === "string");
		expect(stickyTexts).toContain("Manuals");
	});
});
