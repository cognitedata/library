import { describe, expect, it, vi } from "vitest";
import shipped from "../testing/shippedAppConfig.json";
import type { AppConfig } from "./appConfig";
import { type AppConfigHttpClient, loadAppConfig } from "./loadAppConfig";

// Partial appConfig double so this branch can force a validation throw.
vi.mock("./appConfig", async () => {
	const actual =
		await vi.importActual<typeof import("./appConfig")>("./appConfig");
	return {
		...actual,
		assertAppConfig(value: unknown): asserts value is AppConfig {
			if (
				value != null &&
				typeof value === "object" &&
				"forceNonError" in value
			) {
				throw "bad section";
			}
			const assertConfig: (value: unknown) => asserts value is AppConfig =
				actual.assertAppConfig;
			assertConfig(value);
		},
	};
});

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

function http(dataFor: (path: string) => unknown) {
	return client(async (path) => ({ data: dataFor(path), status: 200 }));
}

describe("loadAppConfig branches", () => {
	it("classifies 401 from a response status", async () => {
		const httpClient = client(async () => {
			throw { response: { status: 401 } };
		});
		await expect(loadAppConfig(httpClient)).rejects.toMatchObject({
			reason: "no_access",
		});
	});

	it("ignores non-http rejections", async () => {
		for (const error of [
			null,
			"down",
			{ status: "nope" },
			{ response: null },
			{ response: { status: "x" } },
		]) {
			const httpClient = client(async () => {
				throw error;
			});
			await expect(loadAppConfig(httpClient)).rejects.toBe(error);
		}
	});

	it("rethrows errors that are not access failures", async () => {
		const httpClient = client(async () => {
			throw new Error("timeout");
		});
		await expect(loadAppConfig(httpClient)).rejects.toThrow("timeout");
	});

	it("rejects a model that does not expose the view version", async () => {
		const httpClient = http((path) => {
			if (path.includes("datamodels")) {
				return {
					items: [
						{
							externalId: "WOCConfig_SOL",
							views: [{ space: "dm_sol_woc_app", externalId: "WOCConfig" }],
						},
					],
				};
			}
			return { items: [] };
		});
		await expect(loadAppConfig(httpClient)).rejects.toMatchObject({
			reason: "not_found",
		});
	});

	it("rejects a missing node and incomplete property bags", async () => {
		const cases: unknown[] = [
			{ items: [] },
			{ items: ["nope"] },
			{ items: [{ properties: null }] },
			{ items: [{ properties: { other: {} } }] },
			{ items: [{ properties: { dm_sol_woc_app: { "Other/v1": {} } } }] },
		];
		for (const body of cases) {
			const httpClient = http((path) =>
				path.includes("datamodels") ? model : body
			);
			await expect(loadAppConfig(httpClient)).rejects.toMatchObject({
				reason: "not_found",
			});
		}
	});

	it("rejects a missing data model list", async () => {
		const httpClient = http(() => ({}));
		await expect(loadAppConfig(httpClient)).rejects.toMatchObject({
			reason: "not_found",
		});
	});

	it("wraps a non-error section failure", async () => {
		const httpClient = http((path) => {
			if (path.includes("datamodels")) return model;
			return {
				items: [
					{
						properties: {
							dm_sol_woc_app: {
								"WOCConfig/v1": {
									schemaVersion: 1,
									name: "n",
									description: "d",
									...shipped,
									forceNonError: true,
								},
							},
						},
					},
				],
			};
		});
		await expect(loadAppConfig(httpClient)).rejects.toMatchObject({
			reason: "bad_section",
			message: "Config node has an invalid section.",
		});
	});
});
