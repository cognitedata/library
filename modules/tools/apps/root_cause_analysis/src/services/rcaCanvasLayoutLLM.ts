/**
 * Generate RCA industrial canvas layout plans via CDF Chat Completions.
 *
 * Accepts raw RCA report markdown and uses an LLM to extract each possible
 * root-cause pathway (with 5-why steps and cited evidence) into a layout plan.
 */

import type { CogniteClient } from "@cognite/sdk";

import { resolveAppConfig } from "@/app-config/load";
import { renderPromptTemplate } from "@/app-config/prompt-template";
import type { AppConfig } from "@/app-config/types";
import { callJsonCompletion } from "@/services/callJsonCompletion";
import {
	parseRcaCanvasLayoutPlan,
	type RcaCanvasLayoutPlan,
} from "@/services/rcaCanvasLayoutTypes";
import {
	formatRcaDataCatalogForPrompt,
	type RcaDataCatalog,
} from "@/services/rcaDataCatalog";

export interface GenerateRcaCanvasLayoutPlanInput {
	rcaText: string;
	catalog: RcaDataCatalog;
}

export function buildLayoutPrompt(
	input: GenerateRcaCanvasLayoutPlanInput,
	config?: AppConfig
): string {
	const { limits, prompts } = resolveAppConfig(config);
	const rcaText = input.rcaText.trim().slice(0, limits.maxPromptReportChars);

	return renderPromptTemplate(prompts.canvasLayout, {
		jsonSchema: prompts.canvasLayoutJsonSchema,
		rcaText: rcaText || "(empty report)",
		catalogText: formatRcaDataCatalogForPrompt(input.catalog),
	});
}

export async function generateRcaCanvasLayoutPlan(
	client: CogniteClient,
	project: string,
	input: GenerateRcaCanvasLayoutPlanInput,
	config?: AppConfig
): Promise<RcaCanvasLayoutPlan> {
	const { llm } = resolveAppConfig(config);
	const prompt = buildLayoutPrompt(input, config);

	return callJsonCompletion(client, project, prompt, {
		maxTokens: llm.canvasLayout.maxCompletionTokens,
		temperature: llm.canvasLayout.temperature,
		parse: parseRcaCanvasLayoutPlan,
		config,
	});
}
