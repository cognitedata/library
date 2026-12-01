/**
 * Select supplementary time series for the RCA canvas primary-asset section
 * via CDF Chat Completions.
 */

import type { CogniteClient } from '@cognite/sdk';

import { callChatCompletions } from '@/services/chatCompletions';
import {
  extractJsonFromLlmContent,
  parseTimeSeriesSelectionPlan,
} from '@/services/rcaCanvasTimeSeriesSelectionTypes';
import {
  type CatalogInstanceRef,
  MAX_RCA_CANVAS_SUPPLEMENTARY_TIME_SERIES,
  type RcaDataCatalog,
  catalogInstanceKey,
  formatTimeSeriesForSelectionPrompt,
} from '@/services/rcaDataCatalog';

const SELECTION_JSON_SCHEMA = `{
  "selectedTimeSeries": [
    {
      "space": "from list only",
      "externalId": "from list only",
      "reason": "optional short rationale"
    }
  ]
}`;

const MAX_RCA_TEXT_CHARS = 80_000;

const SELECTION_FAILED_WARNING =
  'Time series selection failed; including all time series on the canvas.';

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
): string {
  const rcaText = input.rcaText.trim().slice(0, MAX_RCA_TEXT_CHARS);
  const candidatesJson = JSON.stringify(
    formatTimeSeriesForSelectionPrompt(
      input.catalog.timeSeries,
      input.catalog,
    ),
    null,
    2,
  );

  return [
    'You are selecting time series for the primary-asset context section of an industrial root-cause analysis canvas.',
    'Read the RCA report below and respond with ONLY a single JSON object matching this schema (no markdown prose):',
    SELECTION_JSON_SCHEMA,
    '',
    'Selection rules:',
    `- Select at most ${MAX_RCA_CANVAS_SUPPLEMENTARY_TIME_SERIES} entries.`,
    '- Use only space/externalId pairs from the candidate list — never invent IDs.',
    '- Prefer sensors cited or implied in the RCA report.',
    '- Prefer units and names aligned with the failure mode and symptoms described in the report.',
    '- Be lenient in your selection of time series.  If in doubt about selecting a time series, select it, ',
    `  but do not exceed ${MAX_RCA_CANVAS_SUPPLEMENTARY_TIME_SERIES} time series.`,
    '',
    '=== RCA REPORT ===',
    rcaText || '(empty report)',
    '',
    `=== CANDIDATE TIME SERIES (select from these only, ${input.catalog.timeSeries.length} total) ===`,
    candidatesJson,
  ].join('\n');
}

export function resolveSelectedTimeSeries(
  plan: { selectedTimeSeries: Array<{ space: string; externalId: string }> },
  catalog: RcaDataCatalog,
  maxCount: number = MAX_RCA_CANVAS_SUPPLEMENTARY_TIME_SERIES,
): { timeSeries: CatalogInstanceRef[]; warnings: string[] } {
  const warnings: string[] = [];
  const byKey = new Map(
    catalog.timeSeries.map((ts) => [
      catalogInstanceKey(ts.space, ts.externalId),
      ts,
    ]),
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
      `Time series selection exceeded cap of ${maxCount}; truncated.`,
    );
  }

  return { timeSeries: selected, warnings };
}

export async function selectSupplementaryTimeSeries(
  client: CogniteClient,
  project: string,
  input: SelectSupplementaryTimeSeriesInput,
): Promise<SelectSupplementaryTimeSeriesResult> {
  const all = input.catalog.timeSeries;
  if (all.length <= MAX_RCA_CANVAS_SUPPLEMENTARY_TIME_SERIES) {
    return { timeSeries: all, warnings: [] };
  }

  const prompt = buildTimeSeriesSelectionPrompt(input);

  const requestOnce = async (extraInstruction?: string) => {
    const messages = [
      {
        role: 'system' as const,
        content:
          'You output valid JSON only. No commentary outside the JSON object.',
      },
      {
        role: 'user' as const,
        content: extraInstruction ? `${prompt}\n\n${extraInstruction}` : prompt,
      },
    ];
    const content = await callChatCompletions(client, project, {
      messages,
      maxCompletionTokens: 4000,
      temperature: 0,
    });
    const raw = extractJsonFromLlmContent(content);
    const plan = parseTimeSeriesSelectionPlan(raw);
    return resolveSelectedTimeSeries(plan, input.catalog);
  };

  try {
    return await requestOnce();
  } catch {
    try {
      return await requestOnce(
        'Your previous response was invalid. Return ONLY corrected JSON matching the schema.',
      );
    } catch {
      return {
        timeSeries: all,
        warnings: [SELECTION_FAILED_WARNING],
      };
    }
  }
}
