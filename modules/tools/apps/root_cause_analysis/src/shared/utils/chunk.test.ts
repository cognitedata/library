import { describe, expect, it } from "vitest";

import { chunk } from "./chunk";

describe(chunk.name, () => {
	it("splits an array into batches of the given size", () => {
		expect(chunk([1, 2, 3, 4, 5], 2)).toEqual([[1, 2], [3, 4], [5]]);
	});

	it("returns an empty array for empty input", () => {
		expect(chunk([], 3)).toEqual([]);
	});

	it("returns a single batch when size exceeds input length", () => {
		expect(chunk(["a", "b"], 10)).toEqual([["a", "b"]]);
	});
});
