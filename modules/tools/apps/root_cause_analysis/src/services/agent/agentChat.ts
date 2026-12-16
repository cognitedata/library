import { type CogniteClient, CogniteError, HttpError } from "@cognite/sdk";

import { resolveAppConfig } from "@/app-config/load";
import { getRcaClientTools } from "@/services/agent/clientTools";
import { executeRcaClientTool } from "@/services/agent/navigateCauseMap";
import {
	createActionReplyMessage,
	extractAllActions,
	type InternalAgentResponse,
	parseSSEText,
} from "@/services/agent/sseStreaming";
import { aiPath, authenticatedPost } from "@/services/cdfHttp";
import { cdfTaskRunner } from "@/shared/utils/semaphore";

export type AgentConversationMessage =
	InternalAgentResponse["response"]["messages"][number];

export interface AgentChatResult {
	text: string;
	raw: InternalAgentResponse;
	conversation: AgentConversationMessage[];
}

export interface ChatWithAgentOptions {
	clientTools?: readonly Record<string, unknown>[];
	onProgress?: (message: string) => void;
	signal?: AbortSignal;
}

function buildErrorHint(status: number): string {
	if (status === 422) {
		return " Check that the agent external IDs in the RCA config node (inst_rca_app_config / rca_config) exist in this CDF project (deploy toolkit agents first).";
	}
	if (status === 401 || status === 403) {
		return " Confirm your user has agents:run on this agent (see README.md).";
	}
	return "";
}

function parseChatResponse(
	data: unknown,
	contentType: string,
	agentId: string,
	onProgress?: (message: string) => void
): InternalAgentResponse {
	if (typeof data !== "string") {
		return data as InternalAgentResponse;
	}
	if (
		contentType.includes("text/event-stream") ||
		contentType.includes("text/plain")
	) {
		return parseSSEText(data, agentId, { onProgress });
	}
	return JSON.parse(data) as InternalAgentResponse;
}

async function postAgentChat(
	client: CogniteClient,
	payload: Record<string, unknown>,
	agentId: string,
	onProgress?: (message: string) => void
): Promise<InternalAgentResponse> {
	const { agents } = resolveAppConfig();

	try {
		const response = await cdfTaskRunner.schedule(() =>
			authenticatedPost<string | InternalAgentResponse>(
				client,
				aiPath(client.project, "agents/chat"),
				{
					data: payload,
					headers: { "cdf-version": agents.chatApiVersion },
					responseType: "text",
				}
			)
		);
		return parseChatResponse(
			response.data,
			response.headers?.["content-type"] ?? "",
			agentId,
			onProgress
		);
	} catch (err) {
		if (err instanceof CogniteError || err instanceof HttpError) {
			throw new Error(
				`Agent chat API error: ${err.status} - ${err.message}${buildErrorHint(err.status)}`
			);
		}
		throw err;
	}
}

function extractAgentText(raw: InternalAgentResponse): string {
	const messages = raw.response?.messages ?? [];
	for (let i = messages.length - 1; i >= 0; i--) {
		const message = messages[i];
		if (message?.role !== "agent") continue;
		const text = message.content?.text;
		if (typeof text === "string" && text.trim().length > 0) {
			return text;
		}
	}
	return "";
}

/**
 * Sends a chat turn to a CDF agent with optional client-tool handling.
 * Auto-approves server-side tool confirmations.
 *
 * The SDK HTTP client buffers each response, so progress events are delivered
 * after a turn completes and `signal` is honoured between turns.
 */
export async function chatWithAgent(
	client: CogniteClient,
	agentId: string,
	userMessage: string,
	options: ChatWithAgentOptions = {}
): Promise<AgentChatResult> {
	const { clientTools, onProgress, signal } = options;
	const toolSchemas = clientTools ?? [];
	let cursor: string | undefined;

	const conversation: AgentConversationMessage[] = [
		{ role: "user", content: { type: "text", text: userMessage } },
	];

	const payload: Record<string, unknown> = {
		agentExternalId: agentId,
		messages: [{ role: "user", content: { type: "text", text: userMessage } }],
		actions: toolSchemas,
		stream: true,
	};

	const maxMessagesPerTurn = resolveAppConfig().agents.maxMessagesPerTurn;

	for (let turn = 0; turn < maxMessagesPerTurn; turn++) {
		signal?.throwIfAborted();
		if (cursor) payload.cursor = cursor;

		const raw = await postAgentChat(client, payload, agentId, onProgress);
		signal?.throwIfAborted();

		if (raw.response?.cursor) {
			cursor = raw.response.cursor;
		}

		if (raw.response?.messages?.length) {
			conversation.push(...raw.response.messages);
		}

		const actions = extractAllActions(raw);
		if (actions.length === 0) {
			return { text: extractAgentText(raw), raw, conversation };
		}

		const followups: Array<Record<string, unknown>> = [];
		for (const action of actions) {
			const actionType = String(action.type ?? "").trim();
			const actionId = String(action.id ?? action.actionId ?? "");

			if (actionType === "clientTool") {
				const toolName = String(
					(action.clientTool as Record<string, unknown> | undefined)?.name ??
						"unknown_tool"
				);
				onProgress?.(`Evaluating: ${toolName}`);
				const execResult = executeRcaClientTool(action);
				followups.push(
					createActionReplyMessage("clientTool", actionId, execResult.text)
				);
			} else if (actionType === "toolConfirmation") {
				followups.push(createActionReplyMessage("toolConfirmation", actionId));
			}
		}

		if (followups.length === 0) {
			return { text: extractAgentText(raw), raw, conversation };
		}

		for (const followup of followups) {
			conversation.push(followup as AgentConversationMessage);
		}

		payload.agentExternalId = agentId;
		payload.cursor = cursor;
		payload.messages = followups;
		payload.actions = toolSchemas;
	}

	throw new Error(
		`Max agent messages per turn reached (${maxMessagesPerTurn})`
	);
}

/** RCA analysis chat — registers navigate_cause_map client tool for live ISO walk. */
export async function chatWithRcaAgent(
	client: CogniteClient,
	agentId: string,
	userMessage: string,
	onProgress?: (message: string) => void,
	signal?: AbortSignal
): Promise<AgentChatResult> {
	return chatWithAgent(client, agentId, userMessage, {
		clientTools: getRcaClientTools(),
		onProgress,
		signal,
	});
}
