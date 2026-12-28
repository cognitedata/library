import { beforeEach, describe, expect, it, vi } from "vitest";
import { resolveAppConfig } from "@/app-config/load";
import type { RcaDataCatalog } from "@/services/rcaDataCatalog";
import {
	buildTimeSeriesSelectionPrompt,
	resolveSelectedTimeSeries,
	selectSupplementaryTimeSeries,
} from "./rcaCanvasTimeSeriesSelectionLLM";

const MAX_RCA_CANVAS_SUPPLEMENTARY_TIME_SERIES =
	resolveAppConfig().limits.canvasMaxSupplementaryTimeSeries;

const mockCallChatCompletions = vi.fn();

// Isolates LLM selection logic from real chat completions network calls
vi.mock("@/services/chatCompletions", () => ({
	callChatCompletions: (...args: unknown[]) => mockCallChatCompletions(...args),
}));

function minimalCatalog(
	timeSeries: RcaDataCatalog["timeSeries"]
): RcaDataCatalog {
	return {
		primaryAsset: { space: "cdf_cdm", externalId: "pump-1" },
		assetsAndEquipment: [],
		timeSeries,
		files: [],
		workOrders: [],
		notifications: [],
	};
}

describe(resolveSelectedTimeSeries.name, () => {
	it("resolves catalog refs and drops unknown ids with warnings", () => {
		const catalog = minimalCatalog([
			{ space: "sp", externalId: "ts-1", name: "Vibration" },
		]);

		const result = resolveSelectedTimeSeries(
			{
				selectedTimeSeries: [
					{ space: "sp", externalId: "ts-1" },
					{ space: "sp", externalId: "missing" },
				],
			},
			catalog,
			5
		);

		expect(result.timeSeries).toEqual([
			{ space: "sp", externalId: "ts-1", name: "Vibration" },
		]);
		expect(result.warnings[0]).toMatch(/missing/);
	});
});

describe(buildTimeSeriesSelectionPrompt.name, () => {
	it("includes report text and candidate list", () => {
		const prompt = buildTimeSeriesSelectionPrompt({
			rcaText: "High vibration on pump",
			catalog: minimalCatalog([
				{ space: "sp", externalId: "ts-1", name: "Vibration" },
			]),
		});

		expect(prompt).toContain("High vibration on pump");
		expect(prompt).toContain("ts-1");
		expect(prompt).toContain(String(MAX_RCA_CANVAS_SUPPLEMENTARY_TIME_SERIES));
	});
});

describe(selectSupplementaryTimeSeries.name, () => {
	beforeEach(() => {
		mockCallChatCompletions.mockReset();
	});

	it("returns all series when count is within cap without calling LLM", async () => {
		const catalog = minimalCatalog([{ space: "sp", externalId: "ts-1" }]);

		const result = await selectSupplementaryTimeSeries({} as never, "proj", {
			rcaText: "report",
			catalog,
		});

		expect(result).toEqual({ timeSeries: catalog.timeSeries, warnings: [] });
		expect(mockCallChatCompletions).not.toHaveBeenCalled();
	});

	it("uses LLM selection when catalog exceeds cap", async () => {
		const timeSeries = Array.from(
			{ length: MAX_RCA_CANVAS_SUPPLEMENTARY_TIME_SERIES + 1 },
			(_, i) => ({
				space: "sp",
				externalId: `ts-${i}`,
			})
		);
		const catalog = minimalCatalog(timeSeries);
		mockCallChatCompletions.mockResolvedValue(
			JSON.stringify({
				selectedTimeSeries: [{ space: "sp", externalId: "ts-0" }],
			})
		);

		const result = await selectSupplementaryTimeSeries({} as never, "proj", {
			rcaText: "report",
			catalog,
		});

		expect(mockCallChatCompletions).toHaveBeenCalled();
		expect(result.timeSeries).toEqual([{ space: "sp", externalId: "ts-0" }]);
		expect(result.warnings).toEqual([]);
	});

	it("falls back to capped series when LLM responses are invalid (F14)", async () => {
		const timeSeries = Array.from({ length: 70 }, (_, i) => ({
			space: "sp",
			externalId: `ts-${i}`,
		}));
		const catalog = minimalCatalog(timeSeries);
		mockCallChatCompletions.mockRejectedValue(new Error("bad response"));

		const result = await selectSupplementaryTimeSeries({} as never, "proj", {
			rcaText: "report",
			catalog,
		});

		expect(result.timeSeries).toHaveLength(
			MAX_RCA_CANVAS_SUPPLEMENTARY_TIME_SERIES
		);
		expect(result.timeSeries).toEqual(
			timeSeries.slice(0, MAX_RCA_CANVAS_SUPPLEMENTARY_TIME_SERIES)
		);
		expect(result.warnings[0]).toMatch(/selection failed/i);
	});
});
