/**
 * Select supplementary time series for the RCA canvas primary-asset section
 * via CDF Chat Completions.
 */

import type { CogniteClient } from "@cognite/sdk";
import { resolveAppConfig } from "@/app-config/load";
import { renderPromptTemplate } from "@/app-config/prompt-template";
import type { AppConfig } from "@/app-config/types";
import { callJsonCompletion } from "@/services/callJsonCompletion";
import { parseTimeSeriesSelectionPlan } from "@/services/rcaCanvasTimeSeriesSelectionTypes";
import {
	type CatalogInstanceRef,
	catalogInstanceKey,
	formatTimeSeriesForSelectionPrompt,
	type RcaDataCatalog,
} from "@/services/rcaDataCatalog";

const SELECTION_FAILED_WARNING =
	"Time series selection failed; including all time series on the canvas.";

export interface SelectSupplementaryTimeSeriesInput {
	rcaText: string;
	catalog: RcaDataCatalog;
}

export interface SelectSupplementaryTimeSeriesResult {
	timeSeries: CatalogInstanceRef[];
	warnings: string[];
}

export function buildTimeSeriesSelectionPrompt(
	input: SelectSupplementaryTimeSeriesInput,
	config?: AppConfig
): string {
	const { limits, prompts } = resolveAppConfig(config);
	const rcaText = input.rcaText.trim().slice(0, limits.maxPromptReportChars);

	return renderPromptTemplate(prompts.timeSeriesSelection, {
		jsonSchema: prompts.timeSeriesSelectionJsonSchema,
		maxSelections: String(limits.canvasMaxSupplementaryTimeSeries),
		rcaText: rcaText || "(empty report)",
		candidateCount: String(input.catalog.timeSeries.length),
		candidatesJson: JSON.stringify(
			formatTimeSeriesForSelectionPrompt(
				input.catalog.timeSeries,
				input.catalog
			),
			null,
			2
		),
	});
}

export function resolveSelectedTimeSeries(
	plan: { selectedTimeSeries: Array<{ space: string; externalId: string }> },
	catalog: RcaDataCatalog,
	maxCount: number = resolveAppConfig().limits.canvasMaxSupplementaryTimeSeries
): { timeSeries: CatalogInstanceRef[]; warnings: string[] } {
	const warnings: string[] = [];
	const byKey = new Map(
		catalog.timeSeries.map((ts) => [
			catalogInstanceKey(ts.space, ts.externalId),
			ts,
		])
	);
	const selected: CatalogInstanceRef[] = [];
	const seen = new Set<string>();

	for (const ref of plan.selectedTimeSeries) {
		if (selected.length >= maxCount) break;

		const key = catalogInstanceKey(ref.space, ref.externalId);
		if (seen.has(key)) continue;
		seen.add(key);

		const catalogRef = byKey.get(key);
		if (!catalogRef) {
			warnings.push(`Dropped time series not in catalog: ${key}`);
			continue;
		}
		selected.push(catalogRef);
	}

	if (plan.selectedTimeSeries.length > maxCount) {
		warnings.push(
			`Time series selection exceeded cap of ${maxCount}; truncated.`
		);
	}

	return { timeSeries: selected, warnings };
}

export async function selectSupplementaryTimeSeries(
	client: CogniteClient,
	project: string,
	input: SelectSupplementaryTimeSeriesInput,
	config?: AppConfig
): Promise<SelectSupplementaryTimeSeriesResult> {
	const resolved = resolveAppConfig(config);
	const all = input.catalog.timeSeries;
	if (all.length <= resolved.limits.canvasMaxSupplementaryTimeSeries) {
		return { timeSeries: all, warnings: [] };
	}

	const prompt = buildTimeSeriesSelectionPrompt(input, config);

	try {
		return await callJsonCompletion(client, project, prompt, {
			maxTokens: resolved.llm.timeSeriesSelection.maxCompletionTokens,
			temperature: resolved.llm.timeSeriesSelection.temperature,
			parse: (raw) => {
				const plan = parseTimeSeriesSelectionPlan(raw);
				return resolveSelectedTimeSeries(
					plan,
					input.catalog,
					resolved.limits.canvasMaxSupplementaryTimeSeries
				);
			},
			config,
		});
	} catch {
		return {
			timeSeries: all,
			warnings: [SELECTION_FAILED_WARNING],
		};
	}
}
