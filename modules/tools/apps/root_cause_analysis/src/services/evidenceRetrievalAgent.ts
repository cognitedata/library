import type { CogniteClient } from "@cognite/sdk";

import { resolveAppConfig } from "@/app-config/load";
import { renderPromptTemplate } from "@/app-config/prompt-template";
import type { AppConfig } from "@/app-config/types";
import {
	type AgentConversationMessage,
	chatWithAgent,
} from "@/services/agent/agentChat";
import {
	buildEvidenceRetrievalBucketPromptLines,
	createEmptyParsedEvidence,
	getEvidenceRetrievalAgentJsonKeys,
	type ParsedEvidence,
	parseEvidenceAgentPayload,
} from "@/services/dataRetrievalTypes";
import { parseJsonFromAgentResponse } from "@/utils/agentResponse";

export interface EvidenceRetrievalContext {
	assetSpace: string;
	assetExternalId: string;
	problemDescription?: string;
}

type AgentPayload = Record<string, unknown>;

export { parseEvidenceAgentPayload } from "@/services/dataRetrievalTypes";

export function buildEvidenceRetrievalPrompt(
	context: EvidenceRetrievalContext,
	config?: AppConfig
): string {
	const problemDescription = context.problemDescription?.trim();

	// The token sits on the blank line before the instructions, so it carries its own line break.
	return renderPromptTemplate(
		resolveAppConfig(config).prompts.evidenceRetrieval,
		{
			assetSpace: context.assetSpace,
			assetExternalId: context.assetExternalId,
			problemDescriptionLine: problemDescription
				? `Problem description: ${problemDescription}\n`
				: "",
			bucketLines: buildEvidenceRetrievalBucketPromptLines().join("\n"),
			jsonKeys: getEvidenceRetrievalAgentJsonKeys().join(", "),
		}
	);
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
	config?: AppConfig
): Promise<EvidenceRetrievalAgentResult> {
	const agentId = resolveAppConfig(config).agents.dataRetrievalExternalId;
	const prompt = buildEvidenceRetrievalPrompt(context, config);

	const { text, conversation } = await chatWithAgent(client, agentId, prompt, {
		onProgress,
		signal,
	});
	if (!text.trim()) {
		throw new Error("Data retrieval agent returned no text reply");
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
