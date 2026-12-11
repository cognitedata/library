import { describe, expect, it } from "vitest";

import { createMockAppConfig } from "@/__mocks__/app-config";
import type { AppConfig } from "@/app-config/types";

import {
	getAssetSearchViews,
	getCanvasDisplayProperties,
	getInstanceKindView,
	getInstancePreviewConfigForKind,
	getIntakeSelectionConfig,
	getIntakeSelectionKinds,
	getPreviewConfig,
	getPreviewDisplayPropertiesForView,
	getRelatedAssetView,
	type InstanceKind,
} from "./cdfViews";
import { getViews } from "./views";

function withViews(views: Partial<AppConfig["dataModel"]["views"]>): AppConfig {
	const base = createMockAppConfig();
	return createMockAppConfig({
		dataModel: { views: { ...base.dataModel.views, ...views } },
	});
}

describe(getPreviewDisplayPropertiesForView.name, () => {
	it("returns preview config for CogniteAsset (primary)", () => {
		const asset = getRelatedAssetView("asset");
		expect(getPreviewDisplayPropertiesForView(asset)).toBeNull();
	});

	it("returns preview config for CogniteAsset (related equipment)", () => {
		const equipment = getRelatedAssetView("equipment");
		expect(getPreviewDisplayPropertiesForView(equipment)).toBeNull();
	});

	it("returns undefined for unknown views", () => {
		expect(
			getPreviewDisplayPropertiesForView({
				space: "cdf_cdm",
				externalId: "UnknownView",
				version: "v1",
			})
		).toBeUndefined();
	});

	it("treats omitted previewDisplayProperties on asset and equipment as null", () => {
		const base = createMockAppConfig();
		const { previewDisplayProperties: _assetPreview, ...assetMapping } =
			base.viewMappings.asset ?? {};
		const { previewDisplayProperties: _equipPreview, ...equipmentMapping } =
			base.viewMappings.equipment ?? {};
		const config = createMockAppConfig({
			viewMappings: {
				...base.viewMappings,
				asset: assetMapping,
				equipment: equipmentMapping,
			},
		});

		const asset = getRelatedAssetView("asset", config);
		const equipment = getRelatedAssetView("equipment", config);

		expect(asset.preview).toEqual({ displayProperties: null });
		expect(equipment.preview).toEqual({ displayProperties: null });
		expect(getAssetSearchViews(config)).toHaveLength(1);
		expect(getPreviewDisplayPropertiesForView(asset, config)).toBeNull();
	});
});

describe(getCanvasDisplayProperties.name, () => {
	it("returns the configured properties for a view", () => {
		expect(getCanvasDisplayProperties("cdf_cdm", "CogniteFile", "v1")).toEqual([
			"name",
			"description",
			"assets",
			"mimeType",
			"uploadedTime",
		]);
	});

	it("returns undefined for a view that is not configured", () => {
		expect(
			getCanvasDisplayProperties("cdf_cdm", "UnknownView", "v1")
		).toBeUndefined();
	});
});

describe(getRelatedAssetView.name, () => {
	it("exposes entity labels on related asset views", () => {
		expect(getRelatedAssetView("asset").entityLabel).toBe("Asset");
		expect(getRelatedAssetView("equipment").entityLabel).toBe("Equipment");
	});

	it("uses the asset view for equipment-like children", () => {
		const asset = getRelatedAssetView("asset");
		const equipment = getRelatedAssetView("equipment");
		expect(equipment.space).toBe(asset.space);
		expect(equipment.externalId).toBe(asset.externalId);
		expect(equipment.version).toBe(asset.version);
	});
});

describe(getAssetSearchViews.name, () => {
	it("derives asset intake search config from the asset view", () => {
		const searchViews = getAssetSearchViews();
		const asset = getRelatedAssetView("asset");
		expect(searchViews).toHaveLength(1);
		expect(searchViews[0]?.view).toEqual(getViews().asset);
		expect(searchViews[0]?.searchProperties).toEqual(
			asset.search?.searchProperties
		);
		expect(searchViews[0]?.displayNameProperties).toEqual(
			asset.search?.displayNameProperties
		);
		expect(searchViews[0]?.descriptionProperty).toBe(
			asset.search?.descriptionProperty
		);
	});
});

describe("notification and work order views", () => {
	it("targets CogniteNotification with single asset relation in cdf_idm", () => {
		const notification = getInstanceKindView("notification");
		expect(notification).toMatchObject(getViews().notification);
		expect(notification.externalId).toBe("CogniteNotification");
		expect(notification.space).toBe("cdf_idm");
		expect(notification.assetRelations).toEqual([
			{ property: "asset", cardinality: "single", refSource: "primaryAsset" },
		]);
		expect(notification.intake).toEqual({
			dateProperties: ["startTime", "endTime", "scheduledStartTime"],
			dateLabel: "Start time",
		});
		expect(notification.intakeSelection).toEqual({
			kind: "notification",
			badgeVariant: "notification",
			clearLabel: "Clear selected notification",
			searchSectionLabel: "Notifications",
			displayLabelProperties: ["name", "description"],
			detailProperty: "externalId",
		});
	});

	it("exposes instance preview config for notifications and work orders", () => {
		const notification = getInstanceKindView("notification");
		const workOrder = getInstanceKindView("workOrder");
		expect(getPreviewConfig(notification).icon).toBe("notification");
		expect(getPreviewConfig(workOrder).icon).toBe("workOrder");
	});

	it("links work orders via assets list relation in cdf_idm", () => {
		const workOrder = getInstanceKindView("workOrder");
		expect(workOrder.externalId).toBe("CogniteMaintenanceOrder");
		expect(workOrder.space).toBe("cdf_idm");
		expect(workOrder.assetRelations).toEqual([
			{ property: "assets", cardinality: "list", refSource: "primaryAsset" },
		]);
		expect(getInstancePreviewConfigForKind("workOrder").icon).toBe("workOrder");
	});
});

describe("intake selection registry", () => {
	it("lists only the kinds whose views are configured", () => {
		expect(getIntakeSelectionKinds()).toEqual(["notification", "asset"]);
	});

	it("exposes intake selection config derived from view definitions", () => {
		const assetConfig = getIntakeSelectionConfig("asset");
		expect(assetConfig.kind).toBe("asset");
		expect(assetConfig.displayLabelProperties).toEqual(
			getRelatedAssetView("asset").intakeSelection?.displayLabelProperties
		);
		expect(assetConfig.formatDetail).toBe(
			getRelatedAssetView("asset").intakeSelection?.formatDetail
		);
	});
});

const INSTANCE_KINDS = [
	"file",
	"timeSeries",
	"workOrder",
	"notification",
] as const satisfies readonly InstanceKind[];

describe(getInstanceKindView.name, () => {
	it("returns a view for every InstanceKind", () => {
		for (const kind of INSTANCE_KINDS) {
			const view = getInstanceKindView(kind);
			expect(view.instanceKind).toBe(kind);
			expect(view.space).toBeTruthy();
			expect(view.externalId).toBeTruthy();
			expect(view.version).toBeTruthy();
		}
	});

	it("maps file and time series to configured operational views", () => {
		expect(getInstanceKindView("file").externalId).toBe("CogniteFile");
		expect(getInstanceKindView("timeSeries").externalId).toBe(
			"CogniteTimeSeries"
		);
	});

	it("maps notification to CogniteNotification and work orders to CogniteMaintenanceOrder", () => {
		expect(getInstanceKindView("notification").externalId).toBe(
			"CogniteNotification"
		);
		expect(getInstanceKindView("workOrder").externalId).toBe(
			"CogniteMaintenanceOrder"
		);
	});
});

describe("follows the views of the given config", () => {
	it.each([
		{
			name: "getPreviewDisplayPropertiesForView",
			run: () => {
				const moved = {
					space: "my_space",
					externalId: "MyAsset",
					version: "v2",
				};
				const config = withViews({ asset: moved, equipment: moved });
				expect(getPreviewDisplayPropertiesForView(moved, config)).toBeNull();
				expect(
					getPreviewDisplayPropertiesForView(
						{ space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
						config
					)
				).toBeUndefined();
			},
		},
		{
			name: "getCanvasDisplayProperties",
			run: () => {
				const config = withViews({
					file: { space: "my_space", externalId: "MyFile", version: "v3" },
				});
				expect(
					getCanvasDisplayProperties("my_space", "MyFile", "v3", config)
				).toEqual([
					"name",
					"description",
					"assets",
					"mimeType",
					"uploadedTime",
				]);
			},
		},
		{
			name: "getAssetSearchViews",
			run: () => {
				const config = withViews({
					asset: { space: "my_space", externalId: "MyAsset", version: "v2" },
				});
				expect(getAssetSearchViews(config)[0]?.view).toMatchObject({
					space: "my_space",
					externalId: "MyAsset",
				});
			},
		},
		{
			name: "getInstanceKindView (notification)",
			run: () => {
				const config = withViews({
					notification: {
						space: "my_idm",
						externalId: "MyNotif",
						version: "v9",
					},
				});
				expect(getInstanceKindView("notification", config)).toMatchObject({
					space: "my_idm",
					externalId: "MyNotif",
					version: "v9",
					instanceKind: "notification",
				});
			},
		},
		{
			name: "getInstanceKindView (file)",
			run: () => {
				const config = withViews({
					file: { space: "my_space", externalId: "MyFile", version: "v3" },
				});
				expect(getInstanceKindView("file", config)).toMatchObject({
					space: "my_space",
					externalId: "MyFile",
				});
			},
		},
	])("$name", ({ run }) => {
		run();
	});
});

describe("removed view getters", () => {
	it("does not export incident, LIMS, or equipment-tag view getters", async () => {
		const mod = await import("./cdfViews");
		expect("getIncidentView" in mod).toBe(false);
		expect("getLimsSamplePointView" in mod).toBe(false);
		expect("getLimsResultView" in mod).toBe(false);
		expect("getEquipmentTagView" in mod).toBe(false);
	});
});
