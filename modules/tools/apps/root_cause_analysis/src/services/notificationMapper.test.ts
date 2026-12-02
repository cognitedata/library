import { describe, expect, it } from "vitest";
import type { CdfListNode } from "@/services/cdfInstanceQuery";
import { getNotificationView } from "./cdfViews";
import { mapNodeToStartingPointNotification } from "./notificationMapper";
import { getViewPropertyKey } from "./views";

const viewKey = getViewPropertyKey(getNotificationView());

function notificationNode(properties: Record<string, unknown>): CdfListNode {
	return {
		space: getNotificationView().space,
		externalId: "notif-001",
		instanceType: "node",
		properties: {
			[getNotificationView().space]: {
				[viewKey]: properties,
			},
		},
	};
}

describe(mapNodeToStartingPointNotification.name, () => {
	it("maps name, description, due date, and linked asset ref", () => {
		const mapped = mapNodeToStartingPointNotification(
			notificationNode({
				name: "High vibration",
				description: "Compressor alarm",
				startTime: "2026-07-01T08:00:00Z",
				asset: { space: "cdf_cdm", externalId: "pump-1" },
			})
		);

		expect(mapped).toEqual({
			space: getNotificationView().space,
			externalId: "notif-001",
			title: "High vibration",
			description: "Compressor alarm",
			dueDate: "2026-07-01",
			problemDescriptionLines: ["Start time: 2026-07-01"],
			assetRef: { space: "cdf_cdm", externalId: "pump-1" },
		});
	});

	it("falls back to externalId title when name and description are empty", () => {
		const mapped = mapNodeToStartingPointNotification(notificationNode({}));
		expect(mapped.title).toBe("notif-001");
		expect(mapped.description).toBe("notif-001");
	});
});
