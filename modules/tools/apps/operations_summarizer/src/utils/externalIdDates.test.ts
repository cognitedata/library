import { describe, expect, it } from "vitest";
import { findDateRangeAfterPrefix } from "@/utils/externalIdDates";

describe("findDateRangeAfterPrefix", () => {
	it("returns the date range that follows the prefix", () => {
		expect(
			findDateRangeAfterPrefix("x_ops_2026-01-01_2026-01-31", "ops_")
		).toEqual({ start: "2026-01-01", end: "2026-01-31" });
	});

	it("ignores date ranges not preceded by the prefix", () => {
		expect(
			findDateRangeAfterPrefix("2026-01-01_2026-01-31", "ops_")
		).toBeNull();
	});

	it("skips an earlier unprefixed range and finds a later prefixed one", () => {
		expect(
			findDateRangeAfterPrefix(
				"2026-01-01_2026-01-31 ops_2026-02-01_2026-02-28",
				"ops_"
			)
		).toEqual({ start: "2026-02-01", end: "2026-02-28" });
	});

	it("treats regex metacharacters in the prefix literally", () => {
		expect(
			findDateRangeAfterPrefix("aXb2026-01-01_2026-01-02", "a.b")
		).toBeNull();
	});

	it("supports case-insensitive prefix matching", () => {
		expect(
			findDateRangeAfterPrefix("OPS_2026-01-01_2026-01-02", "ops_")
		).toBeNull();
		expect(
			findDateRangeAfterPrefix("OPS_2026-01-01_2026-01-02", "ops_", true)
		).toEqual({ start: "2026-01-01", end: "2026-01-02" });
	});
});
