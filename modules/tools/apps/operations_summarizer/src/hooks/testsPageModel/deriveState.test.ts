import { describe, expect, it } from "vitest";
import type { SummaryInstance } from "@/types/operations";
import { filterSummariesByCreatedDateRange } from "./deriveState";

function makeSummary(externalId: string, createdTime: number): SummaryInstance {
	return {
		externalId,
		space: "ops_summaries",
		createdTime,
		properties: {},
	};
}

describe("filterSummariesByCreatedDateRange (C13b)", () => {
	it("includes a summary created at 12:00 local time on the end date", () => {
		const summaryAtLocalNoon = makeSummary(
			"ops_summary_local_noon",
			new Date(2024, 0, 15, 12, 0, 0).getTime()
		);

		const filtered = filterSummariesByCreatedDateRange(
			[summaryAtLocalNoon],
			"2024-01-15",
			"2024-01-15"
		);

		expect(filtered).toHaveLength(1);
		expect(filtered[0]?.externalId).toBe("ops_summary_local_noon");
	});

	it("includes a summary created mid-day UTC on the end date and excludes the next day", () => {
		const onEndDate = makeSummary(
			"ops_summary_end",
			Date.parse("2024-01-15T14:30:00Z")
		);
		const nextDay = makeSummary(
			"ops_summary_next",
			new Date(2024, 0, 16, 0, 0, 0).getTime()
		);

		const filtered = filterSummariesByCreatedDateRange(
			[onEndDate, nextDay],
			"2024-01-15",
			"2024-01-15"
		);

		expect(filtered.map((s) => s.externalId)).toEqual(["ops_summary_end"]);
	});
});
