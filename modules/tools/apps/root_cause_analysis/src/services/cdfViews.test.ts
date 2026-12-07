import { describe, expect, it } from "vitest";

import { createMockAppConfig } from "@/__mocks__/app-config";
import type { AppConfig } from "@/app-config/types";

import {
	getAssetSearchViews,
	getAssetView,
	getCanvasDisplayProperties,
	getEquipmentView,
	getIncidentView,
	getInstancePreviewConfigForKind,
	getInstancePreviewConfigForView,
	getInstancePreviewViewForKind,
	getIntakeSelectionConfig,
	getIntakeSelectionKinds,
	getNotificationView,
	getPreviewConfig,
	getPreviewDisplayProperties,
	getPreviewDisplayPropertiesForView,
	getRelatedAssetView,
	getRelatedAssetViews,
	getWorkOrderView,
	type InstanceKind,
	resolveViewForInstanceKind,
} from "./cdfViews";
import { getViews } from "./views";

function withViews(views: Partial<AppConfig["dataModel"]["views"]>): AppConfig {
	const base = createMockAppConfig();
	return createMockAppConfig({
		dataModel: { views: { ...base.dataModel.views, ...views } },
	});
}

describe(getPreviewDisplayProperties.name, () => {
	it("returns preview config for CogniteAsset (primary)", () => {
		const asset = getAssetView();
		expect(
			getPreviewDisplayProperties(asset.space, asset.externalId, asset.version)
		).toBeNull();
	});

	it("returns preview config for CogniteAsset (related equipment)", () => {
		const equipment = getEquipmentView();
		expect(
			getPreviewDisplayProperties(
				equipment.space,
				equipment.externalId,
				equipment.version
			)
		).toBeNull();
	});

	it("returns undefined for unknown views", () => {
		expect(
			getPreviewDisplayProperties("cdf_cdm", "UnknownView", "v1")
		).toBeUndefined();
	});

	it("follows the views of the given config", () => {
		const moved = { space: "my_space", externalId: "MyAsset", version: "v2" };
		const config = withViews({ asset: moved, equipment: moved });

		expect(
			getPreviewDisplayProperties("my_space", "MyAsset", "v2", config)
		).toBeNull();
		expect(
			getPreviewDisplayProperties("cdf_cdm", "CogniteAsset", "v1", config)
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

		const asset = getAssetView(config);
		const equipment = getEquipmentView(config);

		expect(asset.preview).toEqual({ displayProperties: null });
		expect(equipment.preview).toEqual({ displayProperties: null });
		expect(getAssetSearchViews(config)).toHaveLength(1);
		expect(
			getPreviewDisplayProperties(
				asset.space,
				asset.externalId,
				asset.version,
				config
			)
		).toBeNull();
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

	it("follows the views of the given config", () => {
		const config = withViews({
			file: { space: "my_space", externalId: "MyFile", version: "v3" },
		});

		expect(
			getCanvasDisplayProperties("my_space", "MyFile", "v3", config)
		).toEqual(["name", "description", "assets", "mimeType", "uploadedTime"]);
	});
});

describe(getRelatedAssetView.name, () => {
	it("maps related asset types to configured views", () => {
		expect(getRelatedAssetView("asset")).toEqual(getAssetView());
		expect(getRelatedAssetView("equipment")).toEqual(getEquipmentView());
	});

	it("exposes entity labels on related asset views", () => {
		const views = getRelatedAssetViews();
		expect(views.asset.entityLabel).toBe("Asset");
		expect(views.equipment.entityLabel).toBe("Equipment");
	});

	it("uses the asset view for equipment-like children", () => {
		const asset = getAssetView();
		const equipment = getEquipmentView();
		expect(equipment.space).toBe(asset.space);
		expect(equipment.externalId).toBe(asset.externalId);
		expect(equipment.version).toBe(asset.version);
	});
});

describe(getPreviewDisplayPropertiesForView.name, () => {
	it("returns preview config from a view definition", () => {
		expect(getPreviewDisplayPropertiesForView(getEquipmentView())).toBeNull();
	});
});

describe(getAssetSearchViews.name, () => {
	it("derives asset intake search config from the asset view", () => {
		const searchViews = getAssetSearchViews();
		const asset = getAssetView();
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

	it("follows the asset view of the given config", () => {
		const config = withViews({
			asset: { space: "my_space", externalId: "MyAsset", version: "v2" },
		});

		expect(getAssetSearchViews(config)[0]?.view).toMatchObject({
			space: "my_space",
			externalId: "MyAsset",
		});
	});
});

describe("notification and work order views", () => {
	it("targets CogniteNotification with single asset relation in cdf_idm", () => {
		const notification = getNotificationView();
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
		const notification = getNotificationView();
		const workOrder = getWorkOrderView();
		expect(getPreviewConfig(notification).icon).toBe("notification");
		expect(
			getInstancePreviewConfigForView(
				notification.space,
				notification.externalId,
				notification.version
			)?.icon
		).toBe("notification");
		expect(getPreviewConfig(workOrder).icon).toBe("workOrder");
		expect(
			getInstancePreviewConfigForView(
				workOrder.space,
				workOrder.externalId,
				workOrder.version
			)?.icon
		).toBe("workOrder");
	});

	it("links work orders via assets list relation in cdf_idm", () => {
		const workOrder = getWorkOrderView();
		expect(workOrder.externalId).toBe("CogniteMaintenanceOrder");
		expect(workOrder.space).toBe("cdf_idm");
		expect(workOrder.assetRelations).toEqual([
			{ property: "assets", cardinality: "list", refSource: "primaryAsset" },
		]);
		expect(getInstancePreviewViewForKind("workOrder")).toEqual(workOrder);
		expect(getInstancePreviewConfigForKind("workOrder").icon).toBe("workOrder");
	});

	it("follows the notification view of the given config", () => {
		const config = withViews({
			notification: { space: "my_idm", externalId: "MyNotif", version: "v9" },
		});

		expect(getNotificationView(config)).toMatchObject({
			space: "my_idm",
			externalId: "MyNotif",
			version: "v9",
			instanceKind: "notification",
		});
		expect(
			getInstancePreviewConfigForView("my_idm", "MyNotif", "v9", config)?.icon
		).toBe("notification");
	});
});

describe("intake selection registry", () => {
	it("lists only the kinds whose views are configured", () => {
		expect(getIntakeSelectionKinds()).toEqual(["notification", "asset"]);
	});

	it("adds incident when its view is configured", () => {
		const config = withViews({
			incident: { space: "s", externalId: "Incident", version: "v1" },
		});

		expect(getIntakeSelectionKinds(config)).toEqual([
			"notification",
			"asset",
			"incident",
		]);
	});

	it("exposes intake selection config derived from view definitions", () => {
		const assetConfig = getIntakeSelectionConfig("asset");
		expect(assetConfig.kind).toBe("asset");
		expect(assetConfig.displayLabelProperties).toEqual(
			getAssetView().intakeSelection?.displayLabelProperties
		);
		expect(assetConfig.formatDetail).toBe(
			getAssetView().intakeSelection?.formatDetail
		);
		expect(getIntakeSelectionConfig("incident").badgeVariant).toBe("incident");
	});
});

describe(getIncidentView.name, () => {
	it("is undefined when the shipped config does not configure it", () => {
		expect(getIncidentView()).toBeUndefined();
	});

	it("uses the configured view and its canvas properties", () => {
		const base = createMockAppConfig();
		const config = createMockAppConfig({
			dataModel: {
				views: {
					...base.dataModel.views,
					incident: { space: "s", externalId: "Incident", version: "v1" },
				},
			},
			viewMappings: {
				...base.viewMappings,
				incident: { canvasDisplayProperties: ["name"] },
			},
		});

		expect(getIncidentView(config)).toMatchObject({
			space: "s",
			externalId: "Incident",
			canvas: { displayProperties: ["name"] },
		});
	});
});

const INSTANCE_KINDS = [
	"file",
	"timeSeries",
	"workOrder",
	"notification",
] as const satisfies readonly InstanceKind[];

describe(resolveViewForInstanceKind.name, () => {
	it("returns a view for every InstanceKind", () => {
		for (const kind of INSTANCE_KINDS) {
			const view = resolveViewForInstanceKind(kind);
			expect(view.instanceKind).toBe(kind);
			expect(view.space).toBeTruthy();
			expect(view.externalId).toBeTruthy();
			expect(view.version).toBeTruthy();
		}
	});

	it("maps file and time series to configured operational views", () => {
		expect(resolveViewForInstanceKind("file").externalId).toBe("CogniteFile");
		expect(resolveViewForInstanceKind("timeSeries").externalId).toBe(
			"CogniteTimeSeries"
		);
	});

	it("maps notification to CogniteNotification and work orders to CogniteMaintenanceOrder", () => {
		expect(resolveViewForInstanceKind("notification").externalId).toBe(
			"CogniteNotification"
		);
		expect(resolveViewForInstanceKind("workOrder").externalId).toBe(
			"CogniteMaintenanceOrder"
		);
	});

	it("follows the views of the given config", () => {
		const config = withViews({
			file: { space: "my_space", externalId: "MyFile", version: "v3" },
		});

		expect(resolveViewForInstanceKind("file", config)).toMatchObject({
			space: "my_space",
			externalId: "MyFile",
		});
	});
});
