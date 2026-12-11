import { describe, expect, it } from "vitest";
import {
	BOX_ANNOTATION_TYPE,
	DEFAULT_FDM_CARD_Z_INDEX,
	RCA_HYPOTHESIS_LABEL_FILL,
	RCA_HYPOTHESIS_LABEL_FONT_SIZE,
	RCA_HYPOTHESIS_LABEL_Z_INDEX,
	RCA_SUMMARY_FONT_SIZE,
	RCA_SUMMARY_Z_INDEX,
	STICKY_NOTE_ANNOTATION_TYPE,
	TEXT_ANNOTATION_TYPE,
} from "@/canvas-builder/constants";
import {
	BOX_PADDING,
	itemRect,
	layoutRcaCanvasSlots,
} from "@/services/rcaCanvasLayoutGeometry";
import type { RcaCanvasLayoutPlan } from "@/services/rcaCanvasLayoutTypes";
import type { RcaDataCatalog } from "@/services/rcaDataCatalog";
import {
	buildCatalogAssetCanvasItem,
	buildFdmCanvasItem,
	createCanvasCatalogIndex,
	createRcaHypothesisLabelItem,
	estimateStickyHeight,
	formatRcaHypothesisLabel,
	formatRcaSummaryText,
	formatStepStickyText,
	RCA_SUMMARY_PREFIX,
	RCA_SUMMARY_TEXT_WIDTH,
	rcaSummaryTextAnnotationItem,
	resolveLayoutPlan,
	stickyNoteItem,
	viewForCatalogAsset,
	wrapTextToWidth,
} from "./rcaCanvasLayoutResolver";

describe(estimateStickyHeight.name, () => {
	it("scales with text length within bounds", () => {
		expect(estimateStickyHeight("short")).toBe(200);
		const long = "x".repeat(500);
		expect(estimateStickyHeight(long)).toBeLessThanOrEqual(800);
		expect(estimateStickyHeight(long)).toBeGreaterThan(200);
	});
});

describe(stickyNoteItem.name, () => {
	it("creates a sticky note canvas annotation", () => {
		const item = stickyNoteItem("Hello");

		expect(item.type).toBe("CanvasAnnotation");
		expect(item.annotationType).toBe(STICKY_NOTE_ANNOTATION_TYPE);
		expect(item.properties?.text).toBe("Hello");
	});
});

describe(createRcaHypothesisLabelItem.name, () => {
	it("creates a green 72px text label for each hypothesis", () => {
		const item = createRcaHypothesisLabelItem(2);

		expect(item.annotationType).toBe(TEXT_ANNOTATION_TYPE);
		expect(item.properties?.text).toBe(formatRcaHypothesisLabel(2));
		expect(item.properties?.style).toEqual({
			fontSize: RCA_HYPOTHESIS_LABEL_FONT_SIZE,
			fill: RCA_HYPOTHESIS_LABEL_FILL,
		});
		expect(item.properties?.zIndex).toBe(RCA_HYPOTHESIS_LABEL_Z_INDEX);
	});
});

describe(formatStepStickyText.name, () => {
	it("labels each why with its step number", () => {
		expect(formatStepStickyText(1, "What failed?", "Seal")).toBe(
			"Why 1: What failed?\nA: Seal"
		);
		expect(formatStepStickyText(3, "Next why?", "Root cause")).toBe(
			"Why 3: Next why?\nA: Root cause"
		);
	});
});

describe(formatRcaSummaryText.name, () => {
	it("prefixes the RCA summary and appends root cause statement", () => {
		expect(formatRcaSummaryText("Seal leak", "Failed gasket")).toBe(
			`${RCA_SUMMARY_PREFIX}Seal leak\n\nFailed gasket`
		);
		expect(formatRcaSummaryText("", "Failed gasket")).toBe(
			`${RCA_SUMMARY_PREFIX}Failed gasket`
		);
	});
});

describe(wrapTextToWidth.name, () => {
	it("wraps long text to estimated line width at 32px", () => {
		const long = "word ".repeat(40).trim();
		const wrapped = wrapTextToWidth(
			long,
			RCA_SUMMARY_TEXT_WIDTH,
			RCA_SUMMARY_FONT_SIZE
		);
		const lines = wrapped.split("\n");

		expect(lines.length).toBeGreaterThan(1);
	});
});

describe(rcaSummaryTextAnnotationItem.name, () => {
	it("creates a 32px text annotation with wrapped summary text", () => {
		const item = rcaSummaryTextAnnotationItem("Seal failure", "Gasket leak");

		expect(item.annotationType).toBe(TEXT_ANNOTATION_TYPE);
		expect(item.properties?.text).toContain(RCA_SUMMARY_PREFIX);
		expect(item.properties?.text).toContain("Seal failure");
		expect(item.properties?.text).toContain("Gasket leak");
		expect(item.properties?.style).toMatchObject({
			fontSize: RCA_SUMMARY_FONT_SIZE,
		});
		expect(item.properties?.zIndex).toBe(RCA_SUMMARY_Z_INDEX);
		expect(RCA_SUMMARY_FONT_SIZE).toBe("32px");
	});
});

describe(createCanvasCatalogIndex.name, () => {
	it("indexes catalog resources by key", () => {
		const catalog = sampleCatalog();
		const index = createCanvasCatalogIndex(catalog);

		expect(index.assets.has("sp:plant")).toBe(true);
		expect(index.timeSeries.has("sp:ts-1")).toBe(true);
		expect(index.files.has("sp:doc-1")).toBe(true);
		expect(index.workOrders.get("sp:wo-1")).toEqual({
			space: "sp",
			externalId: "wo-1",
		});
	});
});

describe(viewForCatalogAsset.name, () => {
	it("resolves equipment and primary asset views", () => {
		const catalog = sampleCatalog();
		const index = createCanvasCatalogIndex(catalog);

		const primaryView = viewForCatalogAsset("sp", "plant", catalog, index);
		const equipmentView = viewForCatalogAsset("sp", "eq-1", catalog, index);

		expect(primaryView.externalId).toBe("CogniteAsset");
		expect(equipmentView.externalId).toBe("CogniteAsset");
	});
});

describe(buildFdmCanvasItem.name, () => {
	it("builds a time series item when present in catalog", () => {
		const catalog = sampleCatalog();
		const index = createCanvasCatalogIndex(catalog);
		const warnings: string[] = [];

		const item = buildFdmCanvasItem(
			{
				resourceType: "timeseries",
				space: "sp",
				externalId: "ts-1",
				label: "Flow",
			},
			catalog,
			index,
			warnings
		);

		expect(item?.type).toBe("fdmInstance");
		expect(item?.instanceExternalId).toBe("ts-1");
		expect(item?.properties).toEqual({ zIndex: DEFAULT_FDM_CARD_Z_INDEX });
		expect(warnings).toEqual([]);
	});

	it("drops refs missing from catalog and records warnings", () => {
		const catalog = sampleCatalog();
		const index = createCanvasCatalogIndex(catalog);
		const warnings: string[] = [];

		const item = buildFdmCanvasItem(
			{
				resourceType: "file",
				space: "sp",
				externalId: "missing-file",
			},
			catalog,
			index,
			warnings
		);

		expect(item).toBeNull();
		expect(warnings[0]).toContain("Dropped file");
	});
});

describe(buildCatalogAssetCanvasItem.name, () => {
	it("builds an asset card for catalog assets", () => {
		const catalog = sampleCatalog();
		const index = createCanvasCatalogIndex(catalog);

		const item = buildCatalogAssetCanvasItem(
			"sp",
			"eq-1",
			catalog,
			index,
			"Pump"
		);

		expect(item.type).toBe("fdmInstance");
		expect(item.instanceExternalId).toBe("eq-1");
		expect(item.label).toBe("Pump");
		expect(item.properties).toEqual({ zIndex: DEFAULT_FDM_CARD_Z_INDEX });
	});
});

describe(resolveLayoutPlan.name, () => {
	it("produces sticky and data slots for RCA steps", () => {
		const catalog = sampleCatalog();
		const plan: RcaCanvasLayoutPlan = {
			rcas: [
				{
					groupNumber: 1,
					title: "RCA 1",
					rootCauseStatement: "Seal failure",
					stickyNote: { text: "RCA group 1" },
					steps: [
						{
							stepNumber: 1,
							question: "What failed?",
							answer: "Mechanical seal",
							fdmRefs: [
								{
									resourceType: "timeseries",
									space: "sp",
									externalId: "ts-1",
								},
							],
							textOnlyEvidence: ["Operator report"],
						},
					],
				},
			],
		};

		const { slots, warnings } = resolveLayoutPlan(plan, catalog);

		expect(warnings).toEqual([]);
		expect(
			slots.some(
				(slot) =>
					slot.kind === "rcaHypothesisLabel" &&
					slot.item.properties?.text === "RCA Hypothesis 1"
			)
		).toBe(true);
		expect(slots.some((s) => s.kind === "rcaHeader")).toBe(true);
		expect(slots.some((s) => s.kind === "stepSticky")).toBe(true);
		const dataItems = slots
			.filter((s) => s.kind === "stepData" && s.item.type === "fdmInstance")
			.map((s) => s.item.instanceExternalId);
		expect(dataItems).toEqual(["ts-1"]);
	});

	it("creates an RCA summary header from rootCauseStatement when stickyNote is absent", () => {
		const catalog = sampleCatalog();
		const plan: RcaCanvasLayoutPlan = {
			rcas: [
				{
					groupNumber: 1,
					title: "RCA 1",
					rootCauseStatement: "Seal failure caused the leak",
					steps: [
						{
							stepNumber: 1,
							question: "What failed?",
							answer: "Mechanical seal",
							fdmRefs: [],
						},
					],
				},
			],
		};

		const { slots } = resolveLayoutPlan(plan, catalog);
		const header = slots.find((slot) => slot.kind === "rcaHeader");

		expect(header?.item.annotationType).toBe(TEXT_ANNOTATION_TYPE);
		expect(header?.item.properties?.text).toContain(
			`${RCA_SUMMARY_PREFIX}Seal failure caused`
		);
		expect(header?.item.properties?.text).toContain("the leak");
	});

	it("builds work order items with suffix catalog matching", () => {
		const catalog = sampleCatalog();
		const index = createCanvasCatalogIndex(catalog);
		const warnings: string[] = [];

		const item = buildFdmCanvasItem(
			{ resourceType: "workorder", space: "sp", externalId: "wo-1" },
			catalog,
			index,
			warnings
		);

		expect(item?.instanceExternalId).toBe("wo-1");
		expect(warnings).toEqual([]);
	});

	it("builds file items from catalog", () => {
		const catalog = sampleCatalog();
		const index = createCanvasCatalogIndex(catalog);
		const warnings: string[] = [];

		const file = buildFdmCanvasItem(
			{
				resourceType: "file",
				space: "sp",
				externalId: "doc-1",
				label: "Manual",
			},
			catalog,
			index,
			warnings
		);

		expect(file?.label).toBe("Manual");
		expect(warnings).toEqual([]);
	});

	it("numbers hypothesis labels top to bottom across multiple RCA rows", () => {
		const catalog = sampleCatalog();
		const plan: RcaCanvasLayoutPlan = {
			rcas: [
				{
					groupNumber: 2,
					title: "RCA 2",
					steps: [
						{
							stepNumber: 1,
							question: "Why?",
							answer: "Because",
							fdmRefs: [],
						},
					],
				},
				{
					groupNumber: 1,
					title: "RCA 1",
					steps: [
						{
							stepNumber: 1,
							question: "Why?",
							answer: "Because",
							fdmRefs: [],
						},
					],
				},
			],
		};

		const { slots } = resolveLayoutPlan(plan, catalog);
		const labels = slots
			.filter((slot) => slot.kind === "rcaHypothesisLabel")
			.sort((a, b) => a.rowIndex - b.rowIndex)
			.map((slot) => slot.item.properties?.text);

		expect(labels).toEqual(["RCA Hypothesis 1", "RCA Hypothesis 2"]);
	});

	it("lays out resolved slots end-to-end with hypothesis label, box, evidence, and missing data", () => {
		const catalog = sampleCatalog();
		const plan: RcaCanvasLayoutPlan = {
			rcas: [
				{
					groupNumber: 1,
					title: "RCA 1",
					stickyNote: { text: "Summary" },
					steps: [
						{
							stepNumber: 1,
							question: "Why?",
							answer: "Because",
							fdmRefs: [
								{ resourceType: "file", space: "sp", externalId: "doc-1" },
								{ resourceType: "workorder", space: "sp", externalId: "wo-1" },
							],
							missingData: ["Leak rate"],
						},
					],
				},
			],
		};

		const { slots } = resolveLayoutPlan(plan, catalog);
		const placed = layoutRcaCanvasSlots(slots);

		const box = placed.find((i) => i.annotationType === BOX_ANNOTATION_TYPE);
		const label = placed.find(
			(i) =>
				i.annotationType === TEXT_ANNOTATION_TYPE &&
				i.properties?.text === "RCA Hypothesis 1"
		);
		const header = placed.find(
			(i) =>
				i.annotationType === TEXT_ANNOTATION_TYPE &&
				typeof i.properties?.text === "string" &&
				i.properties.text.startsWith(RCA_SUMMARY_PREFIX)
		);
		const file = placed.find((i) => i.instanceExternalId === "doc-1");
		const workOrder = placed.find((i) => i.instanceExternalId === "wo-1");
		const missing = placed.find(
			(i) =>
				i.annotationType === STICKY_NOTE_ANNOTATION_TYPE &&
				typeof i.properties?.text === "string" &&
				i.properties.text.startsWith("Missing data:")
		);

		expect(box).toBeDefined();
		expect(label?.properties).toMatchObject({ x: 0, y: 0 });
		const boxRect = box ? itemRect(box) : null;
		expect(boxRect).not.toBeNull();
		expect(header?.properties).toMatchObject({
			x: (boxRect?.x ?? 0) + BOX_PADDING,
			y: (boxRect?.y ?? 0) + BOX_PADDING,
		});
		expect(workOrder?.y).toBe(file?.y);
		expect(missing?.properties?.y as number).toBeGreaterThan(
			(file?.y ?? 0) + (file?.height ?? 0)
		);
	});
});

function sampleCatalog(): RcaDataCatalog {
	return {
		primaryAsset: { space: "sp", externalId: "plant", name: "Plant" },
		assetsAndEquipment: [
			{
				space: "sp",
				externalId: "eq-1",
				type: "equipment",
				name: "Pump",
			},
		],
		timeSeries: [{ space: "sp", externalId: "ts-1", name: "Flow" }],
		files: [{ space: "sp", externalId: "doc-1", name: "Manual" }],
		workOrders: [{ space: "sp", externalId: "wo-1" }],
		notifications: [],
	};
}
