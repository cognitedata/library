import { describe, expect, it } from "vitest";
import shipped from "../testing/shippedAppConfig.json";
import {
	type AppConfigHttpClient,
	AppConfigLoadError,
	loadAppConfig,
} from "./loadAppConfig";

function client(
	handler: (path: string) => Promise<{ data: unknown; status: number }>
): AppConfigHttpClient {
	return {
		project: "demo",
		get: handler as AppConfigHttpClient["get"],
		post: handler as AppConfigHttpClient["post"],
	};
}

const model = {
	items: [
		{
			externalId: "WOCConfig_SOL",
			views: [
				{ space: "dm_sol_woc_app", externalId: "WOCConfig", version: "v1" },
			],
		},
	],
};

function nodeBody(properties: Record<string, unknown>) {
	return {
		items: [
			{
				properties: {
					dm_sol_woc_app: {
						"WOCConfig/v1": properties,
					},
				},
			},
		],
	};
}

describe("loadAppConfig", () => {
	it("maps a valid node", async () => {
		const http = client(async (path) => {
			if (path.includes("datamodels")) return { data: model, status: 200 };
			return {
				data: nodeBody({
					schemaVersion: 1,
					name: "Work Order Classifier",
					description: "desc",
					...shipped,
				}),
				status: 200,
			};
		});
		const config = await loadAppConfig(http);
		expect(config.agent.name).toBe("Work Order Classifier Helper");
		expect(config.fetch.pageLimit).toBe(1000);
	});

	it("reports a missing data model", async () => {
		const http = client(async () => ({ data: { items: [] }, status: 200 }));
		await expect(loadAppConfig(http)).rejects.toMatchObject({
			reason: "not_found",
		});
	});

	it("reports missing access", async () => {
		const http = client(async () => {
			const error = new Error("forbidden") as Error & { status: number };
			error.status = 403;
			throw error;
		});
		await expect(loadAppConfig(http)).rejects.toBeInstanceOf(
			AppConfigLoadError
		);
		await expect(loadAppConfig(http)).rejects.toMatchObject({
			reason: "no_access",
		});
	});

	it("rejects an unsupported schema version", async () => {
		const http = client(async (path) => {
			if (path.includes("datamodels")) return { data: model, status: 200 };
			return { data: nodeBody({ schemaVersion: 2, ...shipped }), status: 200 };
		});
		await expect(loadAppConfig(http)).rejects.toMatchObject({
			reason: "bad_schema",
		});
	});

	it("rejects a malformed section", async () => {
		const http = client(async (path) => {
			if (path.includes("datamodels")) return { data: model, status: 200 };
			return {
				data: nodeBody({ schemaVersion: 1, agent: shipped.agent }),
				status: 200,
			};
		});
		await expect(loadAppConfig(http)).rejects.toMatchObject({
			reason: "bad_section",
		});
	});
});
