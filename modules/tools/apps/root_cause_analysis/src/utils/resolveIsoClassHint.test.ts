import { afterEach, describe, expect, it } from "vitest";
import { createMockAppConfig } from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import type { ResolvedAsset } from "@/types/asset";
import { resolveIsoClassHint } from "./resolveIsoClassHint";

const baseAsset: ResolvedAsset = {
	space: "cdf_cdm",
	externalId: "asset-1",
	name: "Generic Asset",
	description: "Centrifugal pump unit",
	properties: {},
};

describe("resolveIsoClassHint", () => {
	it("prefers classDescription over equipClass", () => {
		const asset: ResolvedAsset = {
			...baseAsset,
			properties: { classDescription: "Heat Exchanger", equipClass: "Pump" },
		};

		expect(resolveIsoClassHint(asset, null)).toBe("Heat Exchanger");
	});

	it("falls back to asset description and selected asset name", () => {
		expect(resolveIsoClassHint(baseAsset, null)).toBe("Centrifugal pump unit");
		expect(
			resolveIsoClassHint(
				{ ...baseAsset, description: "", name: "" },
				{ space: "cdf_cdm", externalId: "x", name: "Compressor A" }
			)
		).toBe("Compressor A");
	});

	it("falls through to name when class properties match no ISO profile (F06)", () => {
		const asset: ResolvedAsset = {
			space: "s",
			externalId: "e",
			name: "Feed pump P-101",
			description: "",
			properties: {
				classDescription: "Process equipment",
				equipClass: "ZZ01",
			},
		};

		expect(resolveIsoClassHint(asset, null)).toBe("Feed pump P-101");
	});

	describe("viewMappings.asset.isoClassProperties from config", () => {
		afterEach(() => installAppConfig(createMockAppConfig()));

		it("reads ISO class property keys from config", () => {
			const base = createMockAppConfig();
			installAppConfig(
				createMockAppConfig({
					viewMappings: {
						...base.viewMappings,
						asset: {
							...base.viewMappings.asset,
							isoClassProperties: ["customIsoClass"],
						},
					},
				})
			);
			const asset: ResolvedAsset = {
				...baseAsset,
				properties: {
					classDescription: "Ignored",
					customIsoClass: "Centrifugal Compressor",
				},
			};

			expect(resolveIsoClassHint(asset, null)).toBe("Centrifugal Compressor");
		});
	});
});
