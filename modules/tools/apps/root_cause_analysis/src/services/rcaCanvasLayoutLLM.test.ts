import { beforeEach, describe, expect, it, vi } from "vitest";
import type { RcaDataCatalog } from "@/services/rcaDataCatalog";
import {
	buildLayoutPrompt,
	generateRcaCanvasLayoutPlan,
} from "./rcaCanvasLayoutLLM";

const mockCallChatCompletions = vi.fn();

// Isolates layout LLM logic from real chat completions network calls
vi.mock("@/services/chatCompletions", () => ({
	callChatCompletions: (...args: unknown[]) => mockCallChatCompletions(...args),
}));

// Module-level service boundary; function under test imports catalog builder directly
vi.mock("@/services/rcaDataCatalog", () => ({
	formatRcaDataCatalogForPrompt: () => "catalog-json",
}));

function minimalCatalog(): RcaDataCatalog {
	return {
		primaryAsset: { space: "cdf_cdm", externalId: "pump-1" },
		assetsAndEquipment: [],
		timeSeries: [],
		files: [],
		workOrders: [],
		notifications: [],
	};
}

describe(generateRcaCanvasLayoutPlan.name, () => {
	beforeEach(() => {
		mockCallChatCompletions.mockReset();
	});

	it("parses valid JSON from chat completions", async () => {
		mockCallChatCompletions.mockResolvedValue(
			JSON.stringify({
				rcas: [
					{
						groupNumber: 1,
						title: "Cause 1",
						steps: [
							{
								stepNumber: 1,
								question: "Why?",
								answer: "Because",
								fdmRefs: [],
							},
						],
					},
				],
			})
		);

		const plan = await generateRcaCanvasLayoutPlan({} as never, "proj", {
			rcaText: "# RCA report",
			catalog: minimalCatalog(),
		});

		expect(plan.rcas[0].title).toBe("Cause 1");
		expect(mockCallChatCompletions).toHaveBeenCalledOnce();
	});

	it("retries once when the first response is invalid", async () => {
		mockCallChatCompletions
			.mockResolvedValueOnce("not json")
			.mockResolvedValueOnce(
				JSON.stringify({
					rcas: [
						{
							groupNumber: 1,
							title: "Retry path",
							steps: [
								{ stepNumber: 1, question: "Q", answer: "A", fdmRefs: [] },
							],
						},
					],
				})
			);

		const plan = await generateRcaCanvasLayoutPlan({} as never, "proj", {
			rcaText: "report",
			catalog: minimalCatalog(),
		});

		expect(plan.rcas[0].title).toBe("Retry path");
		expect(mockCallChatCompletions).toHaveBeenCalledTimes(2);
	});
});

describe(buildLayoutPrompt.name, () => {
	it("renders a valid JSON schema example that parses with JSON.parse", () => {
		const prompt = buildLayoutPrompt({
			rcaText: "report",
			catalog: minimalCatalog(),
		});
		const schemaSection = prompt.split("Extraction rules")[0] ?? "";
		const start = schemaSection.indexOf("{");
		const end = schemaSection.lastIndexOf("}");
		const jsonText = schemaSection.slice(start, end + 1);

		expect(() => JSON.parse(jsonText)).not.toThrow();
	});
});
