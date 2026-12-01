import type { CogniteClient } from '@cognite/sdk';

import { appAgents } from '@/config/appAgents';
import { chatWithAgent, type AgentConversationMessage } from '@/services/agent/agentChat';
import {
  buildEvidenceRetrievalBucketPromptLines,
  createEmptyParsedEvidence,
  getEvidenceRetrievalAgentJsonKeys,
  parseEvidenceAgentPayload,
  type ParsedEvidence,
} from '@/services/dataRetrievalTypes';
import { parseJsonFromAgentResponse } from '@/utils/agentResponse';

export interface EvidenceRetrievalContext {
  assetSpace: string;
  assetExternalId: string;
  problemDescription?: string;
}

type AgentPayload = Record<string, unknown>;

export { parseEvidenceAgentPayload } from '@/services/dataRetrievalTypes';

export function buildEvidenceRetrievalPrompt(context: EvidenceRetrievalContext): string {
  const lines = [
    `Primary asset space: ${context.assetSpace}`,
    `Primary asset external ID: ${context.assetExternalId}`,
  ];
  if (context.problemDescription?.trim()) {
    lines.push(`Problem description: ${context.problemDescription.trim()}`);
  }

  const bucketLines = buildEvidenceRetrievalBucketPromptLines();
  const jsonKeys = getEvidenceRetrievalAgentJsonKeys();

  lines.push(
    '',
    'Retrieve evidence for this asset using the Query tool only.',
    'Bucket every instance by its Cognite view:',
    ...bucketLines,
    'Never place time series, assets, or equipment in files. Omit instances whose view does not match.',
    `Return JSON only with ${jsonKeys.join(', ')} arrays.`,
  );
  return lines.join('\n');
}

export interface EvidenceRetrievalAgentResult {
  evidence: ParsedEvidence;
  conversation: AgentConversationMessage[];
}

export async function callEvidenceRetrievalAgent(
  client: CogniteClient,
  context: EvidenceRetrievalContext,
  onProgress?: (message: string) => void,
  signal?: AbortSignal,
): Promise<EvidenceRetrievalAgentResult> {
  const agentId = appAgents.dataRetrievalId;
  const prompt = buildEvidenceRetrievalPrompt(context);

  const { text, conversation } = await chatWithAgent(client, agentId, prompt, { onProgress, signal });
  if (!text.trim()) {
    throw new Error('Data retrieval agent returned no text reply');
  }

  try {
    const payload = parseJsonFromAgentResponse<AgentPayload>(text);
    return {
      evidence: parseEvidenceAgentPayload(payload, {
        space: context.assetSpace,
        externalId: context.assetExternalId,
      }),
      conversation,
    };
  } catch {
    return { evidence: createEmptyParsedEvidence(), conversation };
  }
}
