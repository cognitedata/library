import { describe, expect, it } from "vitest";
import {
	formatViewReferences,
	parseCommaSeparatedList,
	parseViewReferences,
} from "./viewReferences";

describe("parseCommaSeparatedList", () => {
	it("trims tokens and drops blanks", () => {
		expect(parseCommaSeparatedList(" a , , b,")).toEqual(["a", "b"]);
	});
});

describe("parseViewReferences", () => {
	it("parses space:externalId/version entries", () => {
		expect(
			parseViewReferences("cdf_cdm:CogniteAsset/v1, my_space:Foo/v2")
		).toEqual([
			{ space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
			{ space: "my_space", externalId: "Foo", version: "v2" },
		]);
	});

	it("ignores malformed entries", () => {
		expect(
			parseViewReferences("nonsense, a:b, :b/v1, a:b/, ok:View/v1")
		).toEqual([{ space: "ok", externalId: "View", version: "v1" }]);
	});
});

describe("formatViewReferences", () => {
	it("round-trips with parseViewReferences", () => {
		const views = [
			{ space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
		];
		expect(parseViewReferences(formatViewReferences(views))).toEqual(views);
		expect(formatViewReferences(undefined)).toBe("");
	});
});
