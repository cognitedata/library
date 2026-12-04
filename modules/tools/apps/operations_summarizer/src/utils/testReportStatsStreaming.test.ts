import { afterEach, describe, expect, it, vi } from "vitest";
import { DEFAULT_NODE_PROPERTIES } from "@/__mocks__/defaultNodeProperties";
import { parseAppConfig, setAppConfig } from "@/config/appConfig";
import { computeTestReportStatsRollup } from "./testReportStatsStreaming";

const VIEW_KEY = "cdf_cdm/CogniteFile/v1";

function reportNode(externalId: string, score: number, volume: number) {
	return {
		instanceType: "node" as const,
		externalId,
		space: "ops_summaries",
		properties: {
			[VIEW_KEY]: {
				sourceContext: JSON.stringify({
					similarityScore: score,
					dataAccuracyScore: score,
					newDataCounts: { assets: volume },
				}),
			},
		},
	};
}

function setLimits(
	instanceQueryLimit: number,
	maxInstancesPerDatatype: number
) {
	const raw = structuredClone(DEFAULT_NODE_PROPERTIES);
	const limits = raw.limits as Record<string, unknown>;
	raw.limits = { ...limits, instanceQueryLimit, maxInstancesPerDatatype };
	setAppConfig(parseAppConfig(raw));
}

describe("computeTestReportStatsRollup", () => {
	afterEach(() => {
		setAppConfig(parseAppConfig(DEFAULT_NODE_PROPERTIES));
		vi.restoreAllMocks();
	});

	it("stops and returns partial sums once maxInstancesPerDatatype records are scanned, and logs a warning", async () => {
		setLimits(2, 4);
		const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
		let calls = 0;
		const list = vi.fn().mockImplementation(async () => {
			calls += 1;
			if (calls > 5) {
				throw new Error("unbounded pagination loop");
			}
			return {
				items: [
					reportNode(`test_report_${calls}_a`, 90, 10),
					reportNode(`test_report_${calls}_b`, 70, 5),
				],
				nextCursor: `cursor-${calls}`,
			};
		});

		const result = await computeTestReportStatsRollup({
			instances: { list },
		});

		expect(list).toHaveBeenCalledTimes(2);
		expect(result).toEqual({
			totalTests: 4,
			totalScore: 320,
			totalVolume: 30,
			excellentCount: 2,
			goodCount: 2,
			poorCount: 0,
		});
		expect(warnSpy).toHaveBeenCalledTimes(1);
		expect(String(warnSpy.mock.calls[0]?.[0])).toContain("4");
	});

	it("stops after a page shorter than the limit even though nextCursor is set", async () => {
		setLimits(3, 100);
		let calls = 0;
		const list = vi.fn().mockImplementation(async () => {
			calls += 1;
			if (calls > 1) {
				throw new Error("should not fetch after short page");
			}
			return {
				items: [
					reportNode("test_report_1", 85, 4),
					reportNode("test_report_2", 50, 6),
				],
				nextCursor: "stale-cursor",
			};
		});

		const result = await computeTestReportStatsRollup({
			instances: { list },
		});

		expect(list).toHaveBeenCalledTimes(1);
		expect(result).toEqual({
			totalTests: 2,
			totalScore: 135,
			totalVolume: 10,
			excellentCount: 0,
			goodCount: 1,
			poorCount: 1,
		});
	});

	it("aggregates two full pages then an empty cursor correctly", async () => {
		setLimits(2, 100);
		const list = vi
			.fn()
			.mockResolvedValueOnce({
				items: [
					reportNode("test_report_1", 90, 10),
					reportNode("test_report_2", 70, 5),
				],
				nextCursor: "page-2",
			})
			.mockResolvedValueOnce({
				items: [
					reportNode("test_report_3", 80, 3),
					reportNode("test_report_4", 40, 2),
				],
				nextCursor: undefined,
			});

		const result = await computeTestReportStatsRollup({
			instances: { list },
		});

		expect(list).toHaveBeenCalledTimes(2);
		expect(result).toEqual({
			totalTests: 4,
			totalScore: 280,
			totalVolume: 20,
			excellentCount: 1,
			goodCount: 2,
			poorCount: 1,
		});
	});
});
