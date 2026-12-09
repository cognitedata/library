import { describe, expect, it } from "vitest";
import {
	buildSummaryListFilter,
	buildSummaryListRequest,
	buildSummaryServerFilterFingerprint,
	formatSummaryContentTypeBitmapLine,
	stripSummaryContentTypeBitmapLine,
} from "./summaryListQuery";

describe("summaryListQuery", () => {
	it("buildSummaryServerFilterFingerprint", () => {
		expect(
			buildSummaryServerFilterFingerprint({
				dateFilterEnabled: false,
				dateRange: null,
				contentTypeFilterEnabled: false,
				selectedContentTypes: [],
			})
		).toBe("none");

		const start = new Date("2024-01-01T00:00:00.000Z");
		const end = new Date("2024-01-31T00:00:00.000Z");
		const fp = buildSummaryServerFilterFingerprint({
			dateFilterEnabled: true,
			dateRange: { start, end },
			contentTypeFilterEnabled: true,
			selectedContentTypes: ["assets", "files"],
		});
		expect(fp).toContain("d");
		expect(fp).toContain("c");
		expect(fp).toContain("assets");
		expect(fp).toContain("files");
	});

	it("formatSummaryContentTypeBitmapLine and strip", () => {
		const line = formatSummaryContentTypeBitmapLine([
			"assets",
			"files",
			"work_orders",
			"time_series",
			"equipment",
		]);
		expect(line.startsWith("OPS:")).toBe(true);
		expect(stripSummaryContentTypeBitmapLine(`${line}hello`)).toBe("hello");
	});

	it("podcast external ids do not match operation or test-report prefixes", () => {
		const podcastId = "ops_podcast_ops_summary_x_script";
		for (const variant of ["operation", "test"] as const) {
			const filter = buildSummaryListFilter(variant);
			const clauses = (filter as { and: { prefix?: { value: string } }[] }).and;
			const prefix =
				clauses.find((clause) => clause.prefix)?.prefix?.value ?? "";
			expect(prefix.length).toBeGreaterThan(0);
			expect(podcastId.startsWith(prefix)).toBe(false);
		}
	});

	it("list request leaves the date range to the client (C09)", () => {
		const req = buildSummaryListRequest({
			variant: "operation",
			limit: 10,
			filters: {
				dateFilterEnabled: true,
				dateRange: { start: new Date(2024, 0, 1), end: new Date(2024, 0, 31) },
				contentTypeFilterEnabled: false,
				selectedContentTypes: [],
			},
		});
		expect(JSON.stringify(req.filter)).not.toContain("createdTime");
	});

	it("buildSummaryListFilter includes space and prefix", () => {
		const f = buildSummaryListFilter("test");
		expect(f).toHaveProperty("and");
		const and = (f as { and: unknown[] }).and;
		expect(and.length).toBeGreaterThanOrEqual(2);
	});

	it("buildSummaryListRequest has view source, limit, and createdTime descending sort", () => {
		const req = buildSummaryListRequest({
			variant: "operation",
			limit: 10,
			filters: {
				dateFilterEnabled: false,
				dateRange: null,
				contentTypeFilterEnabled: false,
				selectedContentTypes: [],
			},
		});
		expect(req.instanceType).toBe("node");
		expect(req.limit).toBe(10);
		expect(req.sources?.[0]?.source?.externalId).toBe("CogniteFile");
		expect(req.sort).toEqual([
			{
				property: ["cdf_cdm", "CogniteFile/v1", "uploadedTime"],
				direction: "descending",
				nullsFirst: false,
			},
		]);
	});

	it("buildSummaryListRequest passes cursor when set", () => {
		const req = buildSummaryListRequest({
			variant: "test",
			limit: 5,
			cursor: "abc",
			filters: {
				dateFilterEnabled: false,
				dateRange: null,
				contentTypeFilterEnabled: false,
				selectedContentTypes: [],
			},
		});
		expect(req.cursor).toBe("abc");
	});
});
