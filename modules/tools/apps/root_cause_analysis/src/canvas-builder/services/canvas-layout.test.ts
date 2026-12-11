import { describe, expect, it } from "vitest";
import {
	CARD_HEIGHT,
	CARD_WIDTH,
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
});
