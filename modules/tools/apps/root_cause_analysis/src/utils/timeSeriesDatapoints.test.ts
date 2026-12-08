import { afterEach, describe, expect, it } from "vitest";
import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";

import {
	buildAggregatedDatapointsRequest,
	calculateGranularity,
	formatChartDateRange,
	getLastDaysRange,
	getLastMonthsRange,
	parseChartDatapoints,
} from "./timeSeriesDatapoints";

describe(calculateGranularity.name, () => {
	it("returns minute granularity for short windows", () => {
		const start = Date.parse("2026-01-01T00:00:00Z");
		const end = start + 30 * 60_000;
		expect(calculateGranularity(start, end)).toBe("1m");
	});

	it("returns hour granularity for a two-month preview window", () => {
		const end = Date.parse("2026-07-08T12:00:00Z");
		const start = getLastMonthsRange(2, new Date(end)).start.getTime();
		expect(calculateGranularity(start, end)).toBe("2h");
	});
});

describe(getLastDaysRange.name, () => {
	it("returns a range spanning the requested number of days ending at now", () => {
		const now = new Date("2026-07-08T12:00:00Z");
		const { start, end } = getLastDaysRange(7, now);
		expect(end).toEqual(now);
		expect(start.toISOString()).toBe("2026-07-01T12:00:00.000Z");
	});

	it("can end at a historical timestamp", () => {
		const latest = new Date("2024-03-15T10:30:00Z");
		const { start, end } = getLastDaysRange(7, latest);
		expect(end).toEqual(latest);
		expect(start.toISOString()).toBe("2024-03-08T10:30:00.000Z");
	});
});

describe(formatChartDateRange.name, () => {
	it("formats start and end with a separator", () => {
		const start = new Date("2024-03-08T10:30:00Z");
		const end = new Date("2024-03-15T10:30:00Z");
		expect(formatChartDateRange(start, end)).toContain("–");
		expect(formatChartDateRange(start, end)).toMatch(/Mar/i);
	});
});

describe(buildAggregatedDatapointsRequest.name, () => {
	it("builds an aggregated request for the given window", () => {
		const start = new Date("2024-03-08T10:30:00Z");
		const end = new Date("2024-03-15T10:30:00Z");
		const request = buildAggregatedDatapointsRequest(
			{ space: "sp", externalId: "ts-1" },
			start,
			end
		);
		expect(request.start).toBe(start.getTime());
		expect(request.end).toBe(end.getTime());
		expect(request.aggregates).toEqual(["average", "min", "max", "count"]);
	});
});

describe(parseChartDatapoints.name, () => {
	it("prefers aggregated average values over raw values", () => {
		expect(
			parseChartDatapoints([
				{ timestamp: 1, average: 42, value: 10 },
				{ timestamp: 2, value: 15 },
			])
		).toEqual([
			{ timestamp: 1, value: 42 },
			{ timestamp: 2, value: 15 },
		]);
	});

	it("filters invalid values", () => {
		expect(
			parseChartDatapoints([
				{ timestamp: 1, value: Number.NaN },
				{ timestamp: 2, value: Number.POSITIVE_INFINITY },
				{ timestamp: 3, value: 5 },
			])
		).toEqual([{ timestamp: 3, value: 5 }]);
	});

	it("keeps legitimate values >= 1e6", () => {
		const points = parseChartDatapoints([
			{ timestamp: 1, average: 2e6 },
			{ timestamp: 2, average: 3e6 },
		]);
		expect(points).toEqual([
			{ timestamp: 1, value: 2e6 },
			{ timestamp: 2, value: 3e6 },
		]);
	});
});

describe("datapointsLimit from the config", () => {
	afterEach(() => installAppConfig(createMockAppConfig()));

	it("uses the configured limit for the request and the granularity", () => {
		installAppConfig(createMockAppConfigWithLimits({ datapointsLimit: 10 }));
		const start = new Date("2024-03-08T00:00:00Z");
		const end = new Date("2024-03-08T10:00:00Z");

		const request = buildAggregatedDatapointsRequest(
			{ space: "sp", externalId: "ts-1" },
			start,
			end
		);

		expect(request.limit).toBe(10);
		expect(request.granularity).toBe("60m");
	});
});
