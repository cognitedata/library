/** The prompt text comes from the config node: a changed template must show up in each builder's output. */
import { describe, expect, it } from "vitest";

import {
	createMockAppConfigWithLimits,
	createMockAppConfigWithPrompts,
} from "@/__mocks__/app-config";
import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import { buildEvidenceRetrievalPrompt } from "@/services/evidenceRetrievalAgent";
import {
	buildRcaAnalysisPrompt,
	buildSourceReferencingBlock,
} from "@/services/rcaAnalysisAgent";
import { buildLayoutPrompt } from "@/services/rcaCanvasLayoutLLM";
import { buildTimeSeriesSelectionPrompt } from "@/services/rcaCanvasTimeSeriesSelectionLLM";
import type { RcaDataCatalog } from "@/services/rcaDataCatalog";
import {
	buildRcaPaiaResourceText,
	buildRcaPaiaVisibleSeedMessage,
} from "@/services/rcaPaiaContext";

const catalog: RcaDataCatalog = {
	primaryAsset: { space: "sp", externalId: "pump-1", name: "Feed Pump" },
	assetsAndEquipment: [],
	equipmentTagLinks: [],
	timeSeries: [{ space: "sp", externalId: "ts-vib", name: "Vibration" }],
	files: [],
	workOrders: [],
	notifications: [],
	incidents: [],
	limsSamplePoints: [],
	limsResults: [],
};

const context = {
	assetSpace: "sp",
	assetExternalId: "pump-1",
	assetName: "Booster Pump",
	evidence: createEmptyParsedEvidence(),
};

describe("prompt templates from the config node", () => {
	it("renders the RCA analysis template and its equipment class blocks", () => {
		const config = createMockAppConfigWithPrompts({
			rcaAnalysis:
				"A {{assetSpace}}/{{assetExternalId}}\n{{assetNameLine}}\n\n{{equipmentClassInstruction}}",
			rcaAnalysisEquipmentClassSuggested: "S {{classLabel}} {{classKey}}",
		});

		expect(buildRcaAnalysisPrompt(context, config)).toBe(
			"A sp/pump-1\nAsset name: Booster Pump\nS Pumps cause_map_PU"
		);
	});

	it("renders the unknown equipment class template when no class matches", () => {
		const config = createMockAppConfigWithPrompts({
			rcaAnalysis: "{{equipmentClassInstruction}}",
			rcaAnalysisEquipmentClassUnknown: "UNKNOWN CLASS",
		});

		expect(
			buildRcaAnalysisPrompt(
				{ ...context, assetName: "Thing", assetExternalId: "thing-1" },
				config
			)
		).toBe("UNKNOWN CLASS");
	});

	it("renders the source referencing template", () => {
		const config = createMockAppConfigWithPrompts({
			rcaAnalysisSourceReferencing: "REF\n{{sourceRefLinkExamples}}",
		});

		const lines = buildSourceReferencingBlock(config);
		expect(lines[0]).toBe("REF");
		expect(lines[1]).toContain("https://cdf-source-ref/file/");
	});

	it("renders the evidence retrieval template", () => {
		const config = createMockAppConfigWithPrompts({
			evidenceRetrieval:
				"E {{assetSpace}} {{assetExternalId}} {{jsonKeys}}\n{{problemDescriptionLine}}\n{{bucketLines}}",
		});

		const prompt = buildEvidenceRetrievalPrompt(
			{ assetSpace: "sp", assetExternalId: "pump-1", problemDescription: "x" },
			config
		);
		expect(prompt).toContain("E sp pump-1 files, time_series");
		expect(prompt).toContain("Problem description: x");
		expect(prompt).toContain("- files → file instances only");
	});

	it("renders the canvas layout template", () => {
		const config = createMockAppConfigWithPrompts({
			canvasLayout: "L {{rcaText}} | {{catalogText}} | {{jsonSchema}}",
		});

		const prompt = buildLayoutPrompt(
			{ rcaText: " Bearing wear. ", catalog },
			config
		);
		expect(prompt).toMatch(/^L Bearing wear\. \| .*ts-vib.* \| \{/s);
	});

	it("renders the time series selection template", () => {
		const base = createMockAppConfigWithLimits({
			canvasMaxSupplementaryTimeSeries: 7,
		});
		const config = {
			...base,
			prompts: {
				...base.prompts,
				timeSeriesSelection:
					"T {{maxSelections}}/{{candidateCount}} {{rcaText}} {{candidatesJson}} {{jsonSchema}}",
			},
		};

		const prompt = buildTimeSeriesSelectionPrompt(
			{ rcaText: "", catalog },
			config
		);
		expect(prompt).toMatch(/^T 7\/1 \(empty report\) \[.*ts-vib.*\] \{/s);
	});

	it("renders the Ask Atlas context and seed message templates", () => {
		const config = createMockAppConfigWithPrompts({
			askAtlasContextPrefix: "PREFIX",
			askAtlasContextSuffix: "SUFFIX",
			askAtlasSeedMessage: "SEED",
		});

		expect(buildRcaPaiaResourceText(" report ", config)).toBe(
			"PREFIX\nreport\nSUFFIX"
		);
		expect(buildRcaPaiaVisibleSeedMessage(config)).toBe("SEED");
	});
});
