import { describe, expect, it } from "vitest";
import {
	BOX_ANNOTATION_TYPE,
	POLYLINE_ANNOTATION_TYPE,
	STICKY_NOTE_ANNOTATION_TYPE,
	TEXT_ANNOTATION_TYPE,
} from "@/canvas-builder/constants";
import {
	CARD_HEIGHT,
	CARD_WIDTH,
	ROW_GAP,
} from "@/canvas-builder/services/canvas-layout";
import type { CanvasItem } from "@/canvas-builder/types";
import {
	BOX_PADDING,
	HYPOTHESIS_LABEL_GAP,
	layoutRcaCanvasSlots,
	maxBottomOfItems,
	RCA_ROW_GAP,
	ROW_HEADER_GAP,
	STEP_DATA_GAP,
	STEP_GAP,
	STEP_STICKY_GAP,
	STEP_WIDTH,
} from "@/services/rcaCanvasLayoutGeometry";
import {
	type RcaCanvasLayoutSlot,
	STICKY_WIDTH,
	textAnnotationLayoutHeight,
} from "@/services/rcaCanvasLayoutResolver";

describe("rcaCanvasLayoutGeometry", () => {
	describe("maxBottomOfItems", () => {
		it("returns 0 for an empty list", () => {
			expect(maxBottomOfItems([])).toBe(0);
		});

		it("computes bottom for FDM items using default y and CARD_HEIGHT when omitted", () => {
			const defaultItem = createFdmItem("a");
			const positionedItem = createFdmItem("b", { y: 150, height: 500 });

			expect(maxBottomOfItems([defaultItem])).toBe(CARD_HEIGHT);
			expect(maxBottomOfItems([defaultItem, positionedItem])).toBe(650);
		});

		it("computes bottom for non-text CanvasAnnotation items", () => {
			const sticky = createStickyItem("note", { y: 100, height: 220 });
			const withoutDims: CanvasItem = {
				type: "CanvasAnnotation",
				containerId: "CanvasAnnotation",
				annotationType: STICKY_NOTE_ANNOTATION_TYPE,
			};

			expect(maxBottomOfItems([withoutDims])).toBe(0);
			expect(maxBottomOfItems([withoutDims, sticky])).toBe(320);
		});

		it("uses textAnnotationLayoutHeight for text annotations", () => {
			const textItem = createTextItem("Summary text", { y: 50 });
			const expectedBottom = 50 + textAnnotationLayoutHeight(textItem);

			expect(maxBottomOfItems([textItem])).toBe(expectedBottom);
		});
	});

	describe("layoutRcaCanvasSlots", () => {
		it("returns an empty array when given no slots", () => {
			expect(layoutRcaCanvasSlots([])).toEqual([]);
		});

		it("places hypothesis label, box behind content, header, sticky, and data items", () => {
			const labelItem = createTextItem("Hypothesis 1");
			const headerItem = createTextItem("RCA Summary: Pump trip");
			const stickyItem = createStickyItem("Check seal", {
				width: 500,
				height: 200,
			});
			const dataItem = createFdmItem("ts-1", { height: 300 });

			const slots: RcaCanvasLayoutSlot[] = [
				{ rowIndex: 0, kind: "rcaHypothesisLabel", item: labelItem },
				{ rowIndex: 0, kind: "rcaHeader", item: headerItem },
				{ rowIndex: 0, stepIndex: 0, kind: "stepSticky", item: stickyItem },
				{
					rowIndex: 0,
					stepIndex: 0,
					kind: "stepData",
					dataColumn: 0,
					dataRow: 0,
					item: dataItem,
				},
			];

			const placed = layoutRcaCanvasSlots(slots, 100);

			// Order: hypothesis label, box annotation, header, sticky, data
			expect(placed).toHaveLength(5);
			expect(placed[0].annotationType).toBe(TEXT_ANNOTATION_TYPE);
			expect(placed[0].properties?.x).toBe(0);
			expect(placed[0].properties?.y).toBe(100);

			const expectedBoxY =
				100 + textAnnotationLayoutHeight(labelItem) + HYPOTHESIS_LABEL_GAP;
			expect(placed[1].annotationType).toBe(BOX_ANNOTATION_TYPE);
			expect(placed[1].properties?.x).toBe(0);
			expect(placed[1].properties?.y).toBe(expectedBoxY);

			const contentY = expectedBoxY + BOX_PADDING;
			expect(placed[2].properties?.x).toBe(BOX_PADDING);
			expect(placed[2].properties?.y).toBe(contentY);

			const stepsY =
				contentY + textAnnotationLayoutHeight(headerItem) + ROW_HEADER_GAP;
			expect(placed[3].properties?.x).toBe(BOX_PADDING);
			expect(placed[3].properties?.y).toBe(stepsY);
			expect(placed[3].nodeInstanceId).toBeTruthy();

			const dataY = stepsY + 200 + STEP_STICKY_GAP;
			expect(placed[4].x).toBe(BOX_PADDING);
			expect(placed[4].y).toBe(dataY);
			expect(placed[4].width).toBe(CARD_WIDTH);
			expect(placed[4].height).toBe(300);
		});

		it("orders stepData by dataRow then dataColumn across two columns", () => {
			const col1Row0 = createFdmItem("c1r0", { height: 250 });
			const col0Row1 = createFdmItem("c0r1", { height: 200 });
			const col0Row0 = createFdmItem("c0r0", { height: 300 });

			const slots: RcaCanvasLayoutSlot[] = [
				{
					rowIndex: 0,
					stepIndex: 0,
					kind: "stepData",
					dataColumn: 1,
					dataRow: 0,
					item: col1Row0,
				},
				{
					rowIndex: 0,
					stepIndex: 0,
					kind: "stepData",
					dataColumn: 0,
					dataRow: 1,
					item: col0Row1,
				},
				{
					rowIndex: 0,
					stepIndex: 0,
					kind: "stepData",
					dataColumn: 0,
					dataRow: 0,
					item: col0Row0,
				},
			];

			const placed = layoutRcaCanvasSlots(slots);
			const fdmItems = placed.filter((item) => item.type === "fdmInstance");

			expect(fdmItems.map((i) => i.instanceExternalId)).toEqual([
				"c0r0",
				"c1r0",
				"c0r1",
			]);

			const [first, second, third] = fdmItems;
			expect(first.x).toBe(BOX_PADDING);
			expect(first.y).toBe(BOX_PADDING);

			expect(second.x).toBe(BOX_PADDING + CARD_WIDTH + STEP_DATA_GAP);
			expect(second.y).toBe(BOX_PADDING);

			expect(third.x).toBe(BOX_PADDING);
			expect(third.y).toBe(BOX_PADDING + 300 + ROW_GAP);
		});

		it("pins stepMissingData at dataStartY when left column is empty even if right column has items", () => {
			const rightItem = createFdmItem("wo-1", { height: 600 });
			const missing1 = createStickyItem("Missing data 1", { height: 180 });
			const missing2 = createStickyItem("Missing data 2", { height: 180 });

			const slots: RcaCanvasLayoutSlot[] = [
				{
					rowIndex: 0,
					stepIndex: 0,
					kind: "stepData",
					dataColumn: 1,
					dataRow: 0,
					item: rightItem,
				},
				{
					rowIndex: 0,
					stepIndex: 0,
					kind: "stepMissingData",
					item: missing1,
				},
				{
					rowIndex: 0,
					stepIndex: 0,
					kind: "stepMissingData",
					item: missing2,
				},
			];

			const placed = layoutRcaCanvasSlots(slots);
			const stickies = placed.filter(
				(i) => i.annotationType === STICKY_NOTE_ANNOTATION_TYPE
			);

			expect(stickies).toHaveLength(2);
			expect(stickies[0].properties?.x).toBe(BOX_PADDING);
			expect(stickies[0].properties?.y).toBe(BOX_PADDING);
			expect(stickies[0].properties?.width).toBe(STICKY_WIDTH);

			expect(stickies[1].properties?.x).toBe(BOX_PADDING);
			expect(stickies[1].properties?.y).toBe(
				BOX_PADDING + 180 + STEP_STICKY_GAP
			);
		});

		it("places stepMissingData below left column when left column has items", () => {
			const leftItem = createFdmItem("ts-1", { height: 300 });
			const missing = createStickyItem("Missing data", { height: 150 });

			const slots: RcaCanvasLayoutSlot[] = [
				{
					rowIndex: 0,
					stepIndex: 0,
					kind: "stepData",
					dataColumn: 0,
					dataRow: 0,
					item: leftItem,
				},
				{
					rowIndex: 0,
					stepIndex: 0,
					kind: "stepMissingData",
					item: missing,
				},
			];

			const placed = layoutRcaCanvasSlots(slots);
			const sticky = placed.find(
				(i) => i.annotationType === STICKY_NOTE_ANNOTATION_TYPE
			);

			expect(sticky?.properties?.y).toBe(BOX_PADDING + 300 + STEP_STICKY_GAP);
		});

		it("connects consecutive step stickies with flow arrows and skips non-consecutive steps", () => {
			const slots: RcaCanvasLayoutSlot[] = [
				{
					rowIndex: 0,
					stepIndex: 0,
					kind: "stepSticky",
					item: createStickyItem("Step 0", { height: 200 }),
				},
				{
					rowIndex: 0,
					stepIndex: 1,
					kind: "stepSticky",
					item: createStickyItem("Step 1", { height: 200 }),
				},
				{
					rowIndex: 0,
					stepIndex: 3,
					kind: "stepSticky",
					item: createStickyItem("Step 3", { height: 200 }),
				},
			];

			const placed = layoutRcaCanvasSlots(slots);
			const stickies = placed.filter(
				(i) => i.annotationType === STICKY_NOTE_ANNOTATION_TYPE
			);
			const arrows = placed.filter(
				(i) => i.annotationType === POLYLINE_ANNOTATION_TYPE
			);

			expect(stickies).toHaveLength(3);
			expect(stickies[1].properties?.x).toBe(
				BOX_PADDING + 1 * (STEP_WIDTH + STEP_GAP)
			);
			expect(stickies[2].properties?.x).toBe(
				BOX_PADDING + 3 * (STEP_WIDTH + STEP_GAP)
			);

			expect(arrows).toHaveLength(1);
			expect(arrows[0].properties?.fromId).toBe(stickies[0].nodeInstanceId);
			expect(arrows[0].properties?.toId).toBe(stickies[1].nodeInstanceId);
		});

		it("sorts rows by rowIndex and separates them by RCA_ROW_GAP", () => {
			const row1Item = createFdmItem("r1", { height: 200 });
			const row0Item = createFdmItem("r0", { height: 300 });

			const slots: RcaCanvasLayoutSlot[] = [
				{
					rowIndex: 1,
					stepIndex: 0,
					kind: "stepData",
					dataColumn: 0,
					dataRow: 0,
					item: row1Item,
				},
				{
					rowIndex: 0,
					stepIndex: 0,
					kind: "stepData",
					dataColumn: 0,
					dataRow: 0,
					item: row0Item,
				},
			];

			const placed = layoutRcaCanvasSlots(slots, 0);
			const boxes = placed.filter(
				(i) => i.annotationType === BOX_ANNOTATION_TYPE
			);

			expect(boxes).toHaveLength(2);
			expect(boxes[0].properties?.y).toBe(0);
			const row0Height = 2 * BOX_PADDING + 300;
			expect(boxes[1].properties?.y).toBe(row0Height + RCA_ROW_GAP);
		});

		it("omits box annotation when a row has only a hypothesis label", () => {
			const slots: RcaCanvasLayoutSlot[] = [
				{
					rowIndex: 0,
					kind: "rcaHypothesisLabel",
					item: createTextItem("Lonely label"),
				},
			];

			const placed = layoutRcaCanvasSlots(slots);

			expect(placed).toHaveLength(1);
			expect(placed[0].annotationType).toBe(TEXT_ANNOTATION_TYPE);
		});
	});
});

function createFdmItem(
	externalId: string,
	overrides: Partial<CanvasItem> = {}
): CanvasItem {
	return {
		type: "fdmInstance",
		containerId: "CanvasInstance",
		instanceExternalId: externalId,
		instanceSpace: "sp_data",
		...overrides,
	};
}

function createTextItem(
	text: string,
	propOverrides: Record<string, unknown> = {}
): CanvasItem {
	return {
		type: "CanvasAnnotation",
		containerId: "CanvasAnnotation",
		annotationType: TEXT_ANNOTATION_TYPE,
		properties: {
			text,
			...propOverrides,
		},
	};
}

function createStickyItem(
	text: string,
	propOverrides: Record<string, unknown> = {}
): CanvasItem {
	return {
		type: "CanvasAnnotation",
		containerId: "CanvasAnnotation",
		annotationType: STICKY_NOTE_ANNOTATION_TYPE,
		properties: {
			text,
			...propOverrides,
		},
	};
}
