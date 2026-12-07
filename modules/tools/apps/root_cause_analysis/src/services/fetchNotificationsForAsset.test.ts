import { afterEach, describe, expect, it, vi } from "vitest";
import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";

import { getNotificationView } from "@/services/cdfViews";
import {
	buildNotificationAssetRelationFilters,
	fetchNotificationsForAsset,
} from "@/services/fetchNotificationsForAsset";
import { getViewPropertyKey } from "@/services/views";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";

vi.spyOn(cdfTaskRunner, "schedule").mockImplementation((fn) => fn());

describe("fetchNotificationsForAsset", () => {
	it("queries CogniteNotification via asset single relation", async () => {
		const list = vi.fn().mockResolvedValue({ items: [] });
		const sdk = createMockCogniteClient({ instances: { list } });
		const viewKey = getViewPropertyKey({
			type: "view",
			space: getNotificationView().space,
			externalId: getNotificationView().externalId,
			version: getNotificationView().version,
		});

		await fetchNotificationsForAsset(sdk, "test-space", "pump-1");

		expect(list).toHaveBeenCalledOnce();
		const request = list.mock.calls[0]?.[0] as {
			filter: { equals: Record<string, unknown> };
		};

		expect(request.filter).toEqual({
			equals: {
				property: [getNotificationView().space, viewKey, "asset"],
				value: { space: "test-space", externalId: "pump-1" },
			},
		});
	});

	it("returns empty notifications with warning when the query fails", async () => {
		const list = vi.fn().mockRejectedValue(new Error("view not found"));
		const sdk = createMockCogniteClient({ instances: { list } });

		const result = await fetchNotificationsForAsset(sdk, "cdf_cdm", "pump-1");

		expect(result.notifications).toEqual([]);
		expect(result.warning).toMatch(/notification timeline skipped/i);
	});

	it("maps notification nodes to catalog refs with title and timestamps", async () => {
		const viewKey = getViewPropertyKey({
			type: "view",
			space: getNotificationView().space,
			externalId: getNotificationView().externalId,
			version: getNotificationView().version,
		});
		const list = vi.fn().mockResolvedValue({
			items: [
				{
					space: "DMMNT-ALL-ALL-DMD",
					externalId: "n-1",
					properties: {
						[getNotificationView().space]: {
							[viewKey]: {
								title: "Leak alarm",
								description: "Seal leak",
								sourceCreatedTime: "2026-07-01T12:00:00Z",
							},
						},
					},
				},
			],
		});
		const sdk = createMockCogniteClient({ instances: { list } });

		const result = await fetchNotificationsForAsset(sdk, "cdf_cdm", "pump-1");

		expect(result.notifications).toEqual([
			{
				space: "DMMNT-ALL-ALL-DMD",
				externalId: "n-1",
				name: "Leak alarm",
				description: "Seal leak",
				sourceCreatedTime: "2026-07-01T12:00:00Z",
			},
		]);
	});

	it("schedules instances.list through cdfTaskRunner", async () => {
		const list = vi.fn().mockResolvedValue({ items: [] });
		const sdk = createMockCogniteClient({ instances: { list } });
		const schedule = vi.spyOn(cdfTaskRunner, "schedule");

		await fetchNotificationsForAsset(sdk, "cdf_cdm", "pump-1");

		expect(schedule).toHaveBeenCalledTimes(1);
		expect(list).toHaveBeenCalledOnce();
	});

	// Retains instances.list: relation equals/containsAny/or filters are not text/prefix lookups for search, and instances.query has a different response shape.
	it("retains instances.list with bounded limit and view source for relation filters", async () => {
		const list = vi.fn().mockResolvedValue({ items: [] });
		const sdk = createMockCogniteClient({ instances: { list } });
		const view = getNotificationView();
		const viewKey = getViewPropertyKey({
			type: "view",
			space: view.space,
			externalId: view.externalId,
			version: view.version,
		});

		await fetchNotificationsForAsset(sdk, "test-space", "pump-1");

		expect(list).toHaveBeenCalledWith({
			instanceType: "node",
			sources: [
				{
					source: {
						type: "view",
						space: view.space,
						externalId: view.externalId,
						version: view.version,
					},
				},
			],
			filter: {
				equals: {
					property: [view.space, viewKey, "asset"],
					value: { space: "test-space", externalId: "pump-1" },
				},
			},
			limit: expect.any(Number),
		});
	});

	it("builds containsAny filters for list-cardinality relations", () => {
		const filters = buildNotificationAssetRelationFilters(
			{
				space: getNotificationView().space,
				assetRelations: [
					{
						property: "assets",
						cardinality: "list",
						refSource: "primaryAsset",
					},
				],
			},
			"Notification/0_0_15",
			{ space: "cdf_cdm", externalId: "pump-1" }
		);

		expect(filters[0]).toEqual({
			containsAny: {
				property: [
					getNotificationView().space,
					"Notification/0_0_15",
					"assets",
				],
				values: [{ space: "cdf_cdm", externalId: "pump-1" }],
			},
		});
	});

	it("builds OR filters for related-equipment relations from view config", () => {
		const viewKey = getViewPropertyKey({
			type: "view",
			space: getNotificationView().space,
			externalId: getNotificationView().externalId,
			version: getNotificationView().version,
		});
		const view = {
			space: getNotificationView().space,
			assetRelations: [
				{
					property: "asset",
					cardinality: "single" as const,
					refSource: "primaryAsset" as const,
				},
				{
					property: "equipment",
					cardinality: "single" as const,
					refSource: "relatedEquipment" as const,
				},
			],
		};

		const filters = buildNotificationAssetRelationFilters(
			view,
			viewKey,
			{ space: "cdf_cdm", externalId: "pump-1" },
			[{ space: "cdf_cdm", externalId: "eq-1" }]
		);

		expect(filters).toHaveLength(2);
		expect(filters).toEqual(
			expect.arrayContaining([
				{
					equals: {
						property: [getNotificationView().space, viewKey, "asset"],
						value: { space: "cdf_cdm", externalId: "pump-1" },
					},
				},
				{
					equals: {
						property: [getNotificationView().space, viewKey, "equipment"],
						value: { space: "cdf_cdm", externalId: "eq-1" },
					},
				},
			])
		);
	});
});

describe("assetNotificationsMax from the config", () => {
	afterEach(() => installAppConfig(createMockAppConfig()));

	it("limits the notification query to the configured maximum", async () => {
		installAppConfig(
			createMockAppConfigWithLimits({ assetNotificationsMax: 7 })
		);
		const list = vi.fn().mockResolvedValue({ items: [] });
		const sdk = createMockCogniteClient({ instances: { list } });

		await fetchNotificationsForAsset(sdk, "test-space", "pump-1");

		expect(list.mock.calls[0]?.[0]).toMatchObject({ limit: 7 });
	});

	it("handles deduplication, numeric and fallback timestamps, missing relations, OR filters, and non-Error throws", async () => {
		expect(
			buildNotificationAssetRelationFilters(
				{ space: "cdf_idm", assetRelations: undefined },
				"CogniteNotification/v1",
				{ space: "sp", externalId: "a-1" }
			)
		).toEqual([]);

		const base = createMockAppConfig();
		installAppConfig(
			createMockAppConfig({
				viewMappings: {
					...base.viewMappings,
					notification: {
						...base.viewMappings.notification,
						assetRelations: [],
					},
				},
			})
		);
		const unusedList = vi.fn();
		await expect(
			fetchNotificationsForAsset(
				createMockCogniteClient({ instances: { list: unusedList } }),
				"sp",
				"a-1"
			)
		).resolves.toEqual({ notifications: [] });
		expect(unusedList).not.toHaveBeenCalled();

		installAppConfig(
			createMockAppConfig({
				viewMappings: {
					...base.viewMappings,
					notification: {
						...base.viewMappings.notification,
						assetRelations: [
							{
								property: "asset",
								cardinality: "single",
								refSource: "primaryAsset",
							},
							{
								property: "equipment",
								cardinality: "single",
								refSource: "relatedEquipment",
							},
						],
					},
				},
			})
		);
		const viewKey = getViewPropertyKey({
			type: "view",
			space: getNotificationView().space,
			externalId: getNotificationView().externalId,
			version: getNotificationView().version,
		});
		const epochMs = Date.UTC(2026, 6, 2, 10, 0, 0);
		const list = vi.fn().mockResolvedValueOnce({
			items: [
				{
					space: "sp",
					externalId: "n-epoch",
					properties: {
						[getNotificationView().space]: {
							[viewKey]: {
								name: "Named notification",
								sourceCreatedTime: "not-a-date",
								startTime: epochMs,
							},
						},
					},
				},
				{
					space: "sp",
					externalId: "n-epoch",
				},
				{
					space: "sp",
					externalId: "n-bare",
				},
			],
		});
		const result = await fetchNotificationsForAsset(
			createMockCogniteClient({ instances: { list } }),
			"sp",
			"a-1",
			[{ space: "sp", externalId: "eq-1" }]
		);
		expect(list.mock.calls[0]?.[0]).toMatchObject({
			filter: { or: expect.any(Array) },
		});
		expect(result.notifications).toEqual([
			{
				space: "sp",
				externalId: "n-epoch",
				name: "Named notification",
				sourceCreatedTime: new Date(epochMs).toISOString(),
			},
			{
				space: "sp",
				externalId: "n-bare",
			},
		]);

		const stringFail = vi.fn().mockRejectedValueOnce("timeout");
		const warnResult = await fetchNotificationsForAsset(
			createMockCogniteClient({ instances: { list: stringFail } }),
			"sp",
			"a-1"
		);
		expect(warnResult.warning).toBe("Notification timeline skipped: timeout");
	});
});
