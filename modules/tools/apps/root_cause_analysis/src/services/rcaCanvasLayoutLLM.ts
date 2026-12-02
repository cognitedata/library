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
import { callChatCompletions } from "@/services/chatCompletions";
import {
	extractJsonFromLlmContent,
	parseRcaCanvasLayoutPlan,
	type RcaCanvasLayoutPlan,
} from "@/services/rcaCanvasLayoutTypes";
import {
	formatRcaDataCatalogForPrompt,
	type RcaDataCatalog,
} from "@/services/rcaDataCatalog";

const LAYOUT_JSON_SCHEMA = `{
  "rcas": [
    {
      "groupNumber": 1,
      "title": "Possible Root Cause title from report",
      "rootCauseStatement": "One to two sentence problem description plus a one or two sentence root cause statement",
      "stickyNote": { "text": "Root cause statement + concise 5-whys summary" },
      "steps": [
        {
          "stepNumber": 1,
          "question": "Why did [symptom or prior answer] occur?",
          "answer": "Answer from the report",
          "fdmRefs": [
            {
              "resourceType": "asset|timeseries|file|workorder|incident|limssamplepoint|limsresult",
              "space": "from catalog only",
              "externalId": "from catalog only",
              "label": "optional display label"
            }
          ],
          "textOnlyEvidence": ["optional bullets with no CDF ref for this step"]
          "missingData": ["optional list of data that is missing and how it would be relevant"]
        }
      ]
    }
  ]
}`;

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
		jsonSchema: LAYOUT_JSON_SCHEMA,
		rcaText: rcaText || "(empty report)",
		catalogText: formatRcaDataCatalogForPrompt(input.catalog),
	});
}
export async function generateRcaCanvasLayoutPlan(
	client: CogniteClient,
	project: string,
	input: GenerateRcaCanvasLayoutPlanInput
): Promise<RcaCanvasLayoutPlan> {
	const prompt = buildLayoutPrompt(input);

	const requestOnce = async (extraInstruction?: string) => {
		const messages = [
			{
				role: "system" as const,
				content:
					"You output valid JSON only. No commentary outside the JSON object.",
			},
			{
				role: "user" as const,
				content: extraInstruction ? `${prompt}\n\n${extraInstruction}` : prompt,
			},
		];
		const content = await callChatCompletions(client, project, {
			messages,
			maxCompletionTokens: 20000,
			temperature: 0,
		});
		const raw = extractJsonFromLlmContent(content);
		return parseRcaCanvasLayoutPlan(raw);
	};

	try {
		return await requestOnce();
	} catch {
		return await requestOnce(
			"Your previous response was invalid. Return ONLY corrected JSON matching the schema."
		);
	}
}
