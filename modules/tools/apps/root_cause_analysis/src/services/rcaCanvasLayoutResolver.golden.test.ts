import { describe, expect, it } from "vitest";
import type { RcaDataCatalog } from "@/services/rcaDataCatalog";
import {
	buildFdmCanvasItem,
	createCanvasCatalogIndex,
} from "./rcaCanvasLayoutResolver";
import { buildNotificationTimelineSection } from "./rcaCanvasNotificationTimeline";
import { buildPrimaryAssetSection } from "./rcaCanvasPrimarySection";
import { buildStartingPointSection } from "./rcaCanvasStartingPointSection";

function makeCatalog(): RcaDataCatalog {
	return {
		primaryAsset: {
			space: "asset-sp",
			externalId: "FLOC-100",
			name: "Main Pump",
		},
		assetsAndEquipment: [
			{
				space: "asset-sp",
				externalId: "EQ-200",
				name: "Motor 200",
				type: "equipment",
			},
		],
		timeSeries: [
			{
				space: "ts-sp",
				externalId: "TS-1",
				name: "Vibration",
			},
		],
		files: [
			{
				space: "file-sp",
				externalId: "FILE-1",
				name: "Manual.pdf",
			},
		],
		workOrders: [
			{
				space: "wo-sp",
				externalId: "WO-500",
				name: "Replace bearing",
			},
		],
		notifications: [
			{
				space: "notif-sp",
				externalId: "NOTIF-1",
				name: "High vibration alarm",
				sourceCreatedTime: "2026-01-10T08:00:00Z",
			},
		],
	};
}

describe("RCA canvas FDM item golden outputs", () => {
	it("pins work-order, timeseries, file, and asset fdm items from buildFdmCanvasItem", () => {
		const catalog = makeCatalog();
		const index = createCanvasCatalogIndex(catalog);
		const warnings: string[] = [];

		const workOrder = buildFdmCanvasItem(
			{
				resourceType: "workorder",
				space: "wo-sp",
				externalId: "WO-500",
				label: "WO 500",
			},
			catalog,
			index,
			warnings
		);
		const timeSeries = buildFdmCanvasItem(
			{
				resourceType: "timeseries",
				space: "ts-sp",
				externalId: "TS-1",
				label: "Vibration",
			},
			catalog,
			index,
			warnings
		);
		const file = buildFdmCanvasItem(
			{
				resourceType: "file",
				space: "file-sp",
				externalId: "FILE-1",
				label: "Manual.pdf",
			},
			catalog,
			index,
			warnings
		);
		const asset = buildFdmCanvasItem(
			{
				resourceType: "asset",
				space: "asset-sp",
				externalId: "FLOC-100",
				label: "Main Pump",
			},
			catalog,
			index,
			warnings
		);

		expect(warnings).toEqual([]);
		expect(workOrder).toMatchObject({
			type: "fdmInstance",
			instanceExternalId: "WO-500",
			instanceSpace: "wo-sp",
			label: "WO 500",
			properties: { zIndex: 2 },
			height: 600,
			maxHeight: 600,
		});
		expect(timeSeries).toMatchObject({
			type: "fdmInstance",
			instanceExternalId: "TS-1",
			instanceSpace: "ts-sp",
			label: "Vibration",
			properties: { zIndex: 2 },
		});
		expect(file).toMatchObject({
			type: "fdmInstance",
			instanceExternalId: "FILE-1",
			instanceSpace: "file-sp",
			label: "Manual.pdf",
			properties: { zIndex: 2 },
		});
		expect(asset).toMatchObject({
			type: "fdmInstance",
			instanceExternalId: "FLOC-100",
			instanceSpace: "asset-sp",
			label: "Main Pump",
			properties: { zIndex: 2 },
		});
	});

	it("pins primary section fdm items", () => {
		const catalog = makeCatalog();
		const { items, sectionHeight } = buildPrimaryAssetSection(catalog, 0);
		const fdmItems = items.filter((item) => item.type === "fdmInstance");

		expect(sectionHeight).toBeGreaterThan(0);
		expect(fdmItems.map((i) => i.instanceExternalId)).toEqual([
			"FLOC-100",
			"TS-1",
			"FILE-1",
		]);
		for (const item of fdmItems) {
			expect(item).toMatchObject({
				type: "fdmInstance",
				width: 600,
				height: 400,
				maxWidth: 600,
				maxHeight: 600,
				properties: { zIndex: 2 },
			});
		}
	});

	it("pins notification timeline and starting-point notification fdm items", () => {
		const catalog = makeCatalog();
		const timeline = buildNotificationTimelineSection(catalog, 0);
		const timelineNotif = timeline.items.find(
			(item) => item.type === "fdmInstance"
		);

		expect(timelineNotif).toMatchObject({
			type: "fdmInstance",
			instanceExternalId: "NOTIF-1",
			instanceSpace: "notif-sp",
			label: "High vibration alarm",
			properties: { zIndex: 4 },
			width: 600,
			height: 600,
			maxWidth: 600,
			maxHeight: 600,
		});
		expect(typeof timelineNotif?.nodeInstanceId).toBe("string");

		const startingPoint = buildStartingPointSection(
			catalog,
			{
				problemDescription: "Pump tripped",
				notification: {
					space: "notif-sp",
					externalId: "NOTIF-1",
					title: "High vibration alarm",
					description: "",
				},
			},
			0
		);
		const spNotif = startingPoint.items.find(
			(item) =>
				item.type === "fdmInstance" && item.instanceExternalId === "NOTIF-1"
		);
		expect(spNotif).toMatchObject({
			type: "fdmInstance",
			instanceExternalId: "NOTIF-1",
			instanceSpace: "notif-sp",
			label: "High vibration alarm",
			properties: { zIndex: 4 },
			width: 600,
			height: 600,
			maxWidth: 600,
			maxHeight: 600,
		});
	});
});
