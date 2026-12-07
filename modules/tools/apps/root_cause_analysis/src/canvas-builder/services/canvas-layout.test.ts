import { describe, expect, it } from "vitest";
import {
	CARD_HEIGHT,
	CARD_WIDTH,
	type ColumnLayoutEntry,
	NOTIFICATION_CARD_HEIGHT,
	ROW_GAP,
	WORK_ORDER_CARD_HEIGHT,
} from "./canvas-layout";

describe("canvas-layout", () => {
	it("exports expected card dimension and gap constants", () => {
		expect(ROW_GAP).toBe(40);
		expect(CARD_WIDTH).toBe(600);
		expect(CARD_HEIGHT).toBe(400);
		expect(NOTIFICATION_CARD_HEIGHT).toBe(600);
		expect(WORK_ORDER_CARD_HEIGHT).toBe(600);
	});

	it("uses taller heights for notification and work order cards than default cards", () => {
		expect(NOTIFICATION_CARD_HEIGHT).toBeGreaterThan(CARD_HEIGHT);
		expect(WORK_ORDER_CARD_HEIGHT).toBeGreaterThan(CARD_HEIGHT);
	});

	it("supports ColumnLayoutEntry with a columnIndex and CanvasItem", () => {
		const entry: ColumnLayoutEntry = {
			columnIndex: 1,
			item: {
				type: "fdmInstance",
				containerId: "CanvasInstance",
				instanceExternalId: "wo-1",
				instanceSpace: "sp_data",
				width: CARD_WIDTH,
				height: WORK_ORDER_CARD_HEIGHT,
			},
		};

		expect(entry.columnIndex).toBe(1);
		expect(entry.item.width).toBe(600);
		expect(entry.item.height).toBe(600);
	});
});
