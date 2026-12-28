import { CogniteError, type DataModel } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";
import rawConfig from "@/__mocks__/app-config.fixture.json";
import {
	type AppConfigClient,
	AppConfigLoadError,
	createDmsAppConfigService,
} from "./AppConfigService";

const SCHEMA_SPACE = "dm_sol_rca_app";
const INSTANCE_SPACE = "inst_rca_app_config";
const VIEW_VERSION = "v4";

describe(createDmsAppConfigService.name, () => {
	it("lists the latest data model and retrieves the config node with that view", async () => {
		const client = clientWith({
			models: [model("v2"), model(VIEW_VERSION)],
			items: [nodeItem(rawConfig, VIEW_VERSION)],
		});

		const config = await createDmsAppConfigService(client).load();

		expect(config.agents.rcaAnalysisExternalId).toBe("agent_rca_analysis");
		expect(client.dataModels.list).toHaveBeenCalledWith({
			space: SCHEMA_SPACE,
			allVersions: false,
			limit: 1000,
			inlineViews: true,
		});
		expect(client.instances.retrieve).toHaveBeenCalledWith({
			items: [
				{
					instanceType: "node",
					space: INSTANCE_SPACE,
					externalId: "rca_config",
				},
			],
			sources: [
				{
					source: {
						type: "view",
						space: SCHEMA_SPACE,
						externalId: "RCAConfig",
						version: VIEW_VERSION,
					},
				},
			],
		});
	});

	it("reports schemaMissing when the data model is absent", async () => {
		const client = clientWith({ models: [], items: [] });

		await expect(
			createDmsAppConfigService(client).load()
		).rejects.toMatchObject({
			kind: "schemaMissing",
		});
	});

	it("reports schemaMissing when the view is absent", async () => {
		const client = clientWith({
			models: [
				{
					...model("v1"),
					views: [
						{
							type: "view" as const,
							space: SCHEMA_SPACE,
							externalId: "OtherView",
							version: "v1",
						},
					],
				},
			],
			items: [],
		});

		await expect(
			createDmsAppConfigService(client).load()
		).rejects.toMatchObject({
			kind: "schemaMissing",
		});
		expect(client.instances.retrieve).not.toHaveBeenCalled();
	});

	it("reports notFound when retrieve returns no items", async () => {
		const client = clientWith({ models: [model(VIEW_VERSION)], items: [] });

		await expect(
			createDmsAppConfigService(client).load()
		).rejects.toMatchObject({
			kind: "notFound",
			message: expect.stringMatching(
				/inst_rca_app_config.*rca_config|rca_config.*inst_rca_app_config/
			),
		});
	});

	it("reports notFound on 404", async () => {
		const client = clientWith({
			models: [model(VIEW_VERSION)],
			items: [],
			retrieveError: new CogniteError("missing", 404),
		});

		await expect(
			createDmsAppConfigService(client).load()
		).rejects.toMatchObject({
			kind: "notFound",
		});
	});

	it("reports invalid when properties are not under the resolved view key", async () => {
		const client = clientWith({
			models: [model(VIEW_VERSION)],
			items: [nodeItem(rawConfig, "v1")],
		});

		await expect(
			createDmsAppConfigService(client).load()
		).rejects.toMatchObject({
			kind: "invalid",
		});
	});

	it("reports forbidden on 403", async () => {
		const client = clientWith({
			models: [model(VIEW_VERSION)],
			items: [],
			retrieveError: new CogniteError("denied", 403),
		});
		const service = createDmsAppConfigService(client);

		await expect(service.load()).rejects.toBeInstanceOf(AppConfigLoadError);
		await expect(service.load()).rejects.toMatchObject({ kind: "forbidden" });
	});

	it("reports network for other errors", async () => {
		const client = clientWith({
			models: [model(VIEW_VERSION)],
			items: [],
			retrieveError: new CogniteError("unavailable", 503),
		});

		await expect(
			createDmsAppConfigService(client).load()
		).rejects.toMatchObject({
			kind: "network",
		});
	});

	it("reports unsupportedVersion when schemaVersion is not supported", async () => {
		const client = clientWith({
			models: [model(VIEW_VERSION)],
			items: [nodeItem({ ...rawConfig, schemaVersion: 2 }, VIEW_VERSION)],
		});

		await expect(
			createDmsAppConfigService(client).load()
		).rejects.toMatchObject({
			kind: "unsupportedVersion",
		});
	});

	it("reports invalid with issues when the node does not match the schema", async () => {
		const client = clientWith({
			models: [model(VIEW_VERSION)],
			items: [nodeItem({ ...rawConfig, agents: {} }, VIEW_VERSION)],
		});

		await expect(
			createDmsAppConfigService(client).load()
		).rejects.toMatchObject({
			kind: "invalid",
			issues: expect.arrayContaining([
				expect.stringMatching(/^RCAConfig\.agents\./),
			]),
		});
	});

	it("sorts non-numeric data model versions lexicographically", async () => {
		const client = clientWith({
			models: [model("2026-01"), model("2026-02")],
			items: [nodeItem(rawConfig, "2026-02")],
		});

		const config = await createDmsAppConfigService(client).load();

		expect(config.agents.rcaAnalysisExternalId).toBe("agent_rca_analysis");
		expect(client.instances.retrieve).toHaveBeenCalledWith(
			expect.objectContaining({
				sources: [
					{
						source: expect.objectContaining({ version: "2026-02" }),
					},
				],
			})
		);
	});

	it("skips view entries without a string version and handles missing views array", async () => {
		const modelWithoutViews: DataModel = {
			...model("v1"),
			views: undefined,
		} as DataModel;
		const modelWithUntypedView: DataModel = {
			...model("v2"),
			views: [
				{
					type: "view" as const,
					space: SCHEMA_SPACE,
					externalId: "RCAConfig",
				} as NonNullable<DataModel["views"]>[number],
			],
		};

		await expect(
			createDmsAppConfigService(
				clientWith({ models: [modelWithoutViews], items: [] })
			).load()
		).rejects.toMatchObject({ kind: "schemaMissing" });

		await expect(
			createDmsAppConfigService(
				clientWith({ models: [modelWithUntypedView], items: [] })
			).load()
		).rejects.toMatchObject({ kind: "schemaMissing" });
	});

	it("converts dataModels.list failures and non-Error rejections into load errors", async () => {
		const listErrorClient: AppConfigClient = {
			dataModels: {
				list: vi.fn(() => ({
					autoPagingToArray: vi.fn().mockRejectedValue("socket closed"),
				})),
			},
			instances: { retrieve: vi.fn() },
		};

		await expect(
			createDmsAppConfigService(listErrorClient).load()
		).rejects.toMatchObject({
			kind: "network",
			message: "Unknown error",
		});

		const passThroughError = new AppConfigLoadError("forbidden", "preset");
		const passThroughClient: AppConfigClient = {
			dataModels: {
				list: vi.fn(() => ({
					autoPagingToArray: vi.fn().mockRejectedValue(passThroughError),
				})),
			},
			instances: { retrieve: vi.fn() },
		};

		await expect(
			createDmsAppConfigService(passThroughClient).load()
		).rejects.toBe(passThroughError);
	});
});

function model(version: string): DataModel {
	return {
		space: SCHEMA_SPACE,
		externalId: "RCAConfig_SOL",
		version,
		isGlobal: false,
		createdTime: 0,
		lastUpdatedTime: 0,
		views: [
			{
				type: "view" as const,
				space: SCHEMA_SPACE,
				externalId: "RCAConfig",
				version,
			},
		],
	} as DataModel;
}

function nodeItem(properties: object, viewVersion: string) {
	return {
		instanceType: "node" as const,
		space: INSTANCE_SPACE,
		externalId: "rca_config",
		properties: {
			[SCHEMA_SPACE]: { [`RCAConfig/${viewVersion}`]: properties },
		},
	};
}

function clientWith(options: {
	models: DataModel[];
	items: unknown[];
	retrieveError?: Error;
}): AppConfigClient {
	const retrieve = options.retrieveError
		? vi.fn().mockRejectedValue(options.retrieveError)
		: vi.fn().mockResolvedValue({ items: options.items });
	return {
		dataModels: {
			list: vi.fn(() => ({
				autoPagingToArray: vi.fn().mockResolvedValue(options.models),
			})),
		},
		instances: { retrieve },
	};
}
