import { describe, expect, it } from "vitest";

import { parseInstanceDirectRef } from "@/utils/cdfDirectRef";

describe(parseInstanceDirectRef.name, () => {
	it.each([
		null,
		undefined,
		"cdf_cdm:pump-1",
		42,
		true,
		{},
		{ space: "cdf_cdm" },
		{ externalId: "pump-1" },
		{ space: "", externalId: "pump-1" },
		{ space: "cdf_cdm", externalId: "   " },
		{ instanceSpace: "cdf_cdm", external_id: "\t\n" },
	])("returns null for invalid input %j", (input) => {
		expect(parseInstanceDirectRef(input)).toBeNull();
	});

	it("parses standard space and externalId fields and trims externalId", () => {
		expect(
			parseInstanceDirectRef({ space: "cdf_cdm", externalId: "  pump-001  " })
		).toEqual({
			space: "cdf_cdm",
			externalId: "pump-001",
		});
	});

	it("parses instanceSpace and external_id alternate keys", () => {
		expect(
			parseInstanceDirectRef({
				instanceSpace: "plant_space",
				external_id: " valve-42 ",
			})
		).toEqual({
			space: "plant_space",
			externalId: "valve-42",
		});
	});

	it("prefers space and externalId over alternate keys when both exist", () => {
		expect(
			parseInstanceDirectRef({
				space: "primary_space",
				instanceSpace: "fallback_space",
				externalId: "primary-id",
				external_id: "fallback-id",
			})
		).toEqual({
			space: "primary_space",
			externalId: "primary-id",
		});
	});

	it("unwraps nested instanceId and instance_id objects recursively", () => {
		expect(
			parseInstanceDirectRef({
				instanceId: { space: "cdf_cdm", externalId: "asset-1" },
			})
		).toEqual({
			space: "cdf_cdm",
			externalId: "asset-1",
		});

		expect(
			parseInstanceDirectRef({
				instance_id: {
					instanceId: { instanceSpace: "ops", external_id: "wo-99" },
				},
			})
		).toEqual({
			space: "ops",
			externalId: "wo-99",
		});
	});

	it("returns null when nested instanceId cannot be parsed", () => {
		expect(
			parseInstanceDirectRef({
				instanceId: { space: "cdf_cdm", externalId: "" },
			})
		).toBeNull();
	});
});
