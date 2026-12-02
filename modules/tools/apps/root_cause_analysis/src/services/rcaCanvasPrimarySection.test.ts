import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
	createMockAppConfig,
	createMockAppConfigWithOptionalViews,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import { BOX_ANNOTATION_TYPE } from "@/canvas-builder/constants";
import type { RcaDataCatalog } from "@/services/rcaDataCatalog";
import { buildPrimaryAssetSection } from "./rcaCanvasPrimarySection";

// The shipped config leaves the optional incident and LIMS views out; these tests need them.
beforeEach(() => installAppConfig(createMockAppConfigWithOptionalViews()));
afterEach(() => installAppConfig(createMockAppConfig()));

describe(buildPrimaryAssetSection.name, () => {
	it("lays out floc boxes with hierarchy and resource cards", () => {
		const catalog = primarySectionCatalog();
		const startY = 400;

		const { items, sectionHeight } = buildPrimaryAssetSection(catalog, startY);

		expect(sectionHeight).toBeGreaterThan(0);
		expect(
			items.some((item) => item.annotationType === BOX_ANNOTATION_TYPE)
		).toBe(true);
		expect(
			items
				.filter((item) => item.type === "fdmInstance")
				.map((item) => item.instanceExternalId)
		).toEqual(expect.arrayContaining(["plant", "tag-1", "eq-1", "ts-1"]));
		const box = items.find(
			(item) => item.annotationType === BOX_ANNOTATION_TYPE
		);
		expect(box?.properties?.y).toBe(startY);
	});

	it("includes file and incident cards in the resource column", () => {
		const catalog = {
			...primarySectionCatalog(),
			files: [
				{
					space: "sp",
					externalId: "doc-1",
					name: "Manual",
					linkedAssetRefs: [{ space: "sp", externalId: "plant" }],
				},
			],
			incidents: [
				{
					space: "sp",
					externalId: "inc-1",
					name: "Trip",
					linkedAssetRefs: [{ space: "sp", externalId: "plant" }],
				},
			],
		};

		const { items } = buildPrimaryAssetSection(catalog, 100);

		expect(
			items
				.filter((item) => item.type === "fdmInstance")
				.map((item) => item.instanceExternalId)
		).toEqual(expect.arrayContaining(["doc-1", "inc-1"]));
	});
});

function primarySectionCatalog(): RcaDataCatalog {
	return {
		primaryAsset: {
			space: "sp",
			externalId: "plant",
			name: "Plant",
			path: ["plant"],
		},
		assetsAndEquipment: [
			{
				space: "sp",
				externalId: "unit-1",
				type: "functionalLocation",
				name: "Unit 1",
				path: ["plant", "unit-1"],
				parentRef: { space: "sp", externalId: "plant" },
			},
			{
				space: "sp",
				externalId: "tag-1",
				type: "equipmentTag",
				name: "FT-101",
				parentRef: { space: "sp", externalId: "unit-1" },
			},
			{
				space: "sp",
				externalId: "eq-1",
				type: "equipment",
				name: "Pump",
				parentRef: { space: "sp", externalId: "unit-1" },
			},
		],
		equipmentTagLinks: [
			{
				equipmentSpace: "sp",
				equipmentExternalId: "eq-1",
				tagSpace: "sp",
				tagExternalId: "tag-1",
			},
		],
		timeSeries: [
			{
				space: "sp",
				externalId: "ts-1",
				name: "Flow",
				linkedAssetRefs: [{ space: "sp", externalId: "tag-1" }],
			},
		],
		files: [],
		workOrders: [],
		notifications: [],
		incidents: [],
		limsSamplePoints: [],
		limsResults: [],
	};
}
