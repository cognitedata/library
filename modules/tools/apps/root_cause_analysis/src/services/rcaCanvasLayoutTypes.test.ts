import { describe, expect, it } from "vitest";

import {
	CANVAS_ANNOTATION_CONTAINER,
	CANVAS_ITEM_TYPE,
	fdmInstanceItem,
	parseRcaCanvasLayoutPlan,
} from "./rcaCanvasLayoutTypes";

describe(parseRcaCanvasLayoutPlan.name, () => {
	it("parses a valid layout plan with steps and fdm refs", () => {
		const plan = parseRcaCanvasLayoutPlan({
			rcas: [
				{
					groupNumber: 1,
					title: "Bearing wear",
					rootCauseStatement: "Worn bearing",
					stickyNote: { text: "Summary" },
					steps: [
						{
							stepNumber: 1,
							question: "Why vibration?",
							answer: "Imbalance",
							fdmRefs: [
								{
									resourceType: "workorder",
									space: "sp",
									externalId: "wo-1",
									label: "Work Order",
								},
							],
							textOnlyEvidence: ["Operator log"],
						},
					],
				},
			],
		});

		expect(plan.rcas).toHaveLength(1);
		expect(plan.rcas[0].steps[0].fdmRefs[0]).toEqual({
			resourceType: "workorder",
			space: "sp",
			externalId: "wo-1",
			label: "Work Order",
		});
		expect(plan.rcas[0].steps[0].textOnlyEvidence).toEqual(["Operator log"]);
	});

	it("throws when rcas is missing or empty", () => {
		expect(() => parseRcaCanvasLayoutPlan({})).toThrow(/rcas array/);
		expect(() => parseRcaCanvasLayoutPlan({ rcas: [] })).toThrow(
			/at least one RCA/
		);
	});

	it("coerces numeric-string groupNumber values (F15)", () => {
		const plan = parseRcaCanvasLayoutPlan({
			rcas: [
				{ groupNumber: "1", title: "A", steps: [] },
				{ groupNumber: 2, title: "B", steps: [] },
			],
		});

		expect(plan.rcas).toHaveLength(2);
		expect(plan.rcas[0].groupNumber).toBe(1);
		expect(plan.rcas[1].groupNumber).toBe(2);
	});

	it("reports dropped malformed RCA rows in warnings (F15)", () => {
		const plan = parseRcaCanvasLayoutPlan({
			rcas: [
				{ groupNumber: "not-a-number", title: "Bad", steps: [] },
				{ groupNumber: 2, title: "Good", steps: [] },
			],
		});

		expect(plan.rcas).toHaveLength(1);
		expect(plan.warnings).toHaveLength(1);
		expect(plan.warnings?.[0]).toMatch(/dropped 1/i);
	});
});

describe("fdmInstanceItem", () => {
	it("builds the 10-field fdmInstance canvas item with optional extra fields", () => {
		const view = {
			type: "view" as const,
			space: "view-sp",
			externalId: "CogniteAsset",
			version: "v1",
		};
		const item = fdmInstanceItem(
			view,
			{ space: "inst-sp", externalId: "ASSET-1" },
			"Pump 1",
			{ height: 600, maxHeight: 600 }
		);

		expect(CANVAS_ITEM_TYPE).toBe("fdmInstance");
		expect(CANVAS_ANNOTATION_CONTAINER).toBe("CanvasAnnotation");
		expect(item).toEqual({
			type: "fdmInstance",
			containerId: expect.any(String),
			instanceExternalId: "ASSET-1",
			instanceSpace: "inst-sp",
			viewExternalId: "CogniteAsset",
			viewSpace: "view-sp",
			viewVersion: "v1",
			label: "Pump 1",
			properties: { zIndex: 2 },
			height: 600,
			maxHeight: 600,
		});
	});
});
