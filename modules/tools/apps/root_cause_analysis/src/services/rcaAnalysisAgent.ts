import type { CogniteClient } from '@cognite/sdk';

import { appAgents } from '@/config/appAgents';
import { getEquipmentProfile } from '@/data/iso14224Reference';
import { chatWithRcaAgent, type AgentConversationMessage } from '@/services/agent/agentChat';
import {
  RCA_REF_RESOURCE_DEFS,
  type ParsedEvidence,
} from '@/services/dataRetrievalTypes';
import type { StartingPointNotification } from '@/types/startingPoint';

const CAUSE_MAP_KEYWORDS: [RegExp, string, string][] = [
  [/heat.?exchanger/i, 'cause_map_HE', 'Heat Exchangers'],
  [/gas.?turbine/i, 'cause_map_CO', 'Compressors (gas turbine)'],
  [/turbine/i, 'cause_map_CO', 'Compressors (gas turbine)'],
  [/separator|pressure.?vessel|vessel/i, 'cause_map_VE', 'Vessels'],
  [/compressor/i, 'cause_map_CO', 'Compressors'],
  [/pump/i, 'cause_map_PU', 'Pumps'],
];

function buildSourceReferencingBlock(): string[] {
  const linkExamples = RCA_REF_RESOURCE_DEFS.map((def) => {
    const label = def.rcaPrompt?.sourceRefLinkLabel ?? def.id;
    const hint = def.rcaPrompt?.sourceRefDisplayHint ?? 'Display Name';
    return `  - ${label}: [${hint}](https://cdf-source-ref/${def.cdfSourceRefType}/<space>/<externalId>)`;
  });

  return [
    '=== SOURCE REFERENCING (IMPORTANT) ===',
    'When your report text references any timeseries, file, work order, notification, asset, or equipment',
    'from the evidence lists below, you MUST use this markdown link format so the UI can render',
    'auditable source badges:',
    ...linkExamples,
    '  - Assets: [Display Name](https://cdf-source-ref/asset/<space>/<externalId>)',
    '  - Equipment: [Display Name](https://cdf-source-ref/equipment/<space>/<externalId>)',
    '',
    'Use the exact space and externalId from the evidence sections below. Prefer asset for functional',
    'locations and CogniteAsset instances. In the shipped Cognite Core mapping, equipment-like children',
    'are also CogniteAsset instances and use the equipment URL segment. If unsure, either segment',
    'is acceptable — the UI resolves the configured view.',
    '',
    'The primary investigation asset and related assets in the RELATED ASSETS section are linkable.',
    'Every mention of a cited data source must use cdf-source-ref links.',
    '',
    'In 5-why tables, use cdf-source-ref links in the Data column when citing evidence.',
    '',
  ];
}

export interface RcaAnalysisContext {
  assetSpace: string;
  assetExternalId: string;
  assetName?: string;
  problemDescription?: string;
  startingNotification?: StartingPointNotification;
  evidence: ParsedEvidence;
}

function buildStartingNotificationBlock(
  notification: StartingPointNotification | undefined,
): string[] {
  if (!notification) return [];

  const lines = [
    '=== INVESTIGATION STARTING NOTIFICATION ===',
    `External ID: ${notification.externalId}`,
    `Title: ${notification.title}`,
  ];
  if (notification.description.trim()) {
    lines.push(`Description: ${notification.description.trim()}`);
  }
  if (notification.dueDate?.trim()) {
    lines.push(`Date: ${notification.dueDate.trim()}`);
  }
  lines.push('');
  return lines;
}

function resolveEquipmentClassGuidance(
  isoClass: string | undefined,
  assetExternalId: string,
  assetName?: string,
): { key: string; label: string } | null {
  for (const text of [isoClass, assetName, assetExternalId]) {
    if (!text) continue;
    for (const [regex, key, label] of CAUSE_MAP_KEYWORDS) {
      if (regex.test(text)) return { key, label };
    }
  }
  return null;
}

export function buildRcaAnalysisPrompt(context: RcaAnalysisContext): string {
  const profile = getEquipmentProfile(
    context.assetName ?? context.assetExternalId ?? context.problemDescription,
  );
  const equipmentGuidance = resolveEquipmentClassGuidance(
    profile?.classLabel,
    context.assetExternalId,
    context.assetName,
  );

  const problemBlock = context.problemDescription?.trim()
    ? ['=== PROBLEM DESCRIPTION ===', context.problemDescription.trim(), '']
    : [];

  const profileBlock = profile
    ? [
        '=== ISO 14224 EQUIPMENT PROFILE (reference) ===',
        `Class: ${profile.classLabel}`,
        `Table: ${profile.isoTableRef}`,
        '',
      ]
    : [];

  const evidenceSections = RCA_REF_RESOURCE_DEFS.flatMap((def) => {
    const items = context.evidence[def.id];
    const label = def.rcaPrompt?.sectionLabel ?? def.id.toUpperCase();
    return [
      `=== ${label} (${items.length}) ===`,
      JSON.stringify(items, null, 2),
      '',
    ];
  });

  const relatedAssetsSection =
    context.evidence.assets.length > 0
      ? [
          `=== RELATED ASSETS AND EQUIPMENT (${context.evidence.assets.length}) ===`,
          JSON.stringify(context.evidence.assets, null, 2),
          '',
        ]
      : [];

  return [
    `Perform a Root Cause Analysis for CogniteAsset ${context.assetSpace}/${context.assetExternalId}.`,
    context.assetName ? `Asset name: ${context.assetName}` : '',
    ...buildStartingNotificationBlock(context.startingNotification),
    ...problemBlock,
    '',
    'You have server tools to query time series datapoints and read document content.',
    'Use them for the most relevant evidence before writing the report.',
    'Consider maintenance notifications and work orders when explaining symptoms and planned work.',
    '',
    '=== ISO 14224 CAUSE MAP NAVIGATION (REQUIRED) ===',
    'You MUST call the `navigate_cause_map` client tool to walk the ISO 14224 hierarchy.',
    'The UI updates live as you evaluate each level.',
    '',
    'Call navigate_cause_map at each level IN ORDER:',
    '',
    'LEVEL 1 — Equipment Class (parent_path: [])',
    ...(equipmentGuidance
      ? [
          `Suggested class: ${equipmentGuidance.label} (${equipmentGuidance.key}).`,
          `Select ${equipmentGuidance.key} unless evidence strongly contradicts.`,
        ]
      : [
          'Determine equipment class from asset name, description, and problem statement.',
          'Select exactly one: cause_map_HE, cause_map_VE, cause_map_CO, or cause_map_PU.',
        ]),
    '',
    'LEVEL 2 — Failure Mode (parent_path: [equipment_class_key])',
    'LEVEL 3 — Failure Mechanism (parent_path: [equipment_class, failure_mode])',
    'LEVEL 4 — Root Cause Category (parent_path: [equipment_class, failure_mode, mechanism])',
    '',
    'For EACH navigate_cause_map call: evaluate ALL siblings with relevant true/false and a brief reason;',
    'set selected_key to the best match.',
    '',
    '=== 5-WHY ROOT CAUSE ANALYSIS (REQUIRED) ===',
    'After cause map navigation, perform a structured 5-Why analysis for each plausible root cause.',
    'Walk from the reported symptom to systemic root cause. Each "why" MUST cite supporting evidence.',
    'If evidence is insufficient for a step, state that explicitly in Missing Data.',
    '',
    'For EACH root cause analysis, include a markdown table with exactly these columns:',
    '| Why? | Response | Data | Missing Data |',
    '| ----- | ----- | ----- | ----- |',
    '| 1. Why … | Answer to why 1 | cdf-source-ref links to cited evidence (or problem statement text when no corpus item applies) | Data gaps that would clarify this step |',
    '| 2. Why … | Answer to why 2 | … | … |',
    '| 3. Why … | … | … | … |',
    '| 4. Why … | … | … | … |',
    '| 5. Why … | Root cause statement | … | … |',
    '',
    'Include at least 5 rows (more if the causal chain requires it). After each table, briefly explain',
    'why this root cause is preferred or alternate, and note any data gaps.',
    '',
    ...buildSourceReferencingBlock(),
    '=== OUTPUT FORMAT (markdown only) ===',
    'Produce the full RCA report with these sections (use ## headers):',
    '',
    '## RCA Evidence Summary',
    '### 1. Incident Summary',
    '- Asset, reported symptom (from problem statement), investigation date',
    '',
    '### 2. Root Cause Analyses',
    '[5-whys table(s) as specified above, one per plausible root cause]',
    '',
    '### 3. Evidence Summary',
    '#### 3.1 Time Series Findings',
    '#### 3.2 Document / File Findings',
    '#### 3.3 Maintenance Notifications',
    '#### 3.4 Work Orders',
    '',
    '### 4. ISO 14224 Classification',
    '- Failure mode, mechanism, and root cause category from the cause map walk',
    '',
    '### 5. Recommendations',
    '- Immediate/corrective, short-term/preventive, and long-term/systemic actions in a markdown table',
    '',
    ...profileBlock,
    ...relatedAssetsSection,
    ...evidenceSections,
    'Return ONLY the markdown report — no JSON wrapper.',
  ]
    .filter((line) => line !== '')
    .join('\n');
}

export interface RcaAnalysisAgentResult {
  text: string;
  conversation: AgentConversationMessage[];
}

export async function callRcaAnalysisAgent(
  client: CogniteClient,
  context: RcaAnalysisContext,
  onProgress?: (message: string) => void,
  signal?: AbortSignal,
): Promise<RcaAnalysisAgentResult> {
  const agentId = appAgents.rcaAnalysisId;
  const prompt = buildRcaAnalysisPrompt(context);

  const { text, conversation } = await chatWithRcaAgent(client, agentId, prompt, onProgress, signal);
  if (!text.trim()) {
    throw new Error('RCA analysis agent returned no text reply');
  }
  return { text, conversation };
}
