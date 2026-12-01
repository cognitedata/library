/**
 * Generate RCA industrial canvas layout plans via CDF Chat Completions.
 *
 * Accepts raw RCA report markdown and uses an LLM to extract each possible
 * root-cause pathway (with 5-why steps and cited evidence) into a layout plan.
 */

import type { CogniteClient } from '@cognite/sdk';

import { callChatCompletions } from '@/services/chatCompletions';
import {
  extractJsonFromLlmContent,
  type RcaCanvasLayoutPlan,
  parseRcaCanvasLayoutPlan,
} from '@/services/rcaCanvasLayoutTypes';
import {
  type RcaDataCatalog,
  formatRcaDataCatalogForPrompt,
} from '@/services/rcaDataCatalog';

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

const MAX_RCA_TEXT_CHARS = 80_000;

export interface GenerateRcaCanvasLayoutPlanInput {
  rcaText: string;
  catalog: RcaDataCatalog;
}

function buildLayoutPrompt(input: GenerateRcaCanvasLayoutPlanInput): string {
  const catalogText = formatRcaDataCatalogForPrompt(input.catalog);
  const rcaText = input.rcaText.trim().slice(0, MAX_RCA_TEXT_CHARS);

  return [
    'You are structuring an industrial canvas layout for a root-cause analysis investigation.',
    'Read the RCA report below and respond with ONLY a single JSON object matching this schema (no markdown prose):',
    LAYOUT_JSON_SCHEMA,
    '',
    'Extraction rules (from the report text):',
    '- Find each independent RCA pathway (e.g. "Possible Root Cause 1", "4.1 Possible Root Cause …").',
    '- For each pathway, extract rootCauseStatement, stickyNote summary, and the full 5-why chain as steps.',
    '- Each step must include question, answer, and fdmRefs for evidence cited in that step.',
    '- Evidence may appear as cdf-source-ref links (https://cdf-source-ref/<type>/<space>/<externalId>) or prose IDs that match the catalog.',
    '- Put evidence on the step where it is cited in the report — do not merge refs across steps.',
    '',
    'Layout rules (for the JSON output):',
    '- One entry in rcas per pathway only — do NOT create an RCA for primary asset / FLOC context.',
    '- groupNumber: sequential starting at 1 in report order; title from the pathway heading.',
    '- steps: one object per 5-why step, stepNumber 1–5 in order, with that step\'s question and answer verbatim from the report.',
    '- fdmRefs on each step: only catalog-backed resources cited as evidence for that step.',
    '- Never invent space or externalId values — use only the data catalog below.',
    '- textOnlyEvidence on a step: short bullets for evidence mentioned in that step with no matching catalog entry.',
    '',
    '=== RCA REPORT ===',
    rcaText || '(empty report)',
    '',
    '=== DATA CATALOG (only valid refs) ===',
    catalogText,
  ].join('\n');
}

export async function generateRcaCanvasLayoutPlan(
  client: CogniteClient,
  project: string,
  input: GenerateRcaCanvasLayoutPlanInput,
): Promise<RcaCanvasLayoutPlan> {
  const prompt = buildLayoutPrompt(input);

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
      'Your previous response was invalid. Return ONLY corrected JSON matching the schema.',
    );
  }
}
