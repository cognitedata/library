import { type CogniteClient, HttpError } from "@cognite/sdk";

import { resolveAppConfig } from "@/app-config/load";
import { getRcaClientTools } from "@/services/agent/clientTools";
import { executeRcaClientTool } from "@/services/agent/navigateCauseMap";
import {
	createActionReplyMessage,
	extractAllActions,
	handleStreamingResponse,
	type InternalAgentResponse,
} from "@/services/agent/sseStreaming";
import { aiPath, getClientConfig } from "@/services/cdfHttp";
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

async function postInternalChat(
	client: CogniteClient,
	project: string,
	payload: Record<string, unknown>,
	agentId: string,
	onProgress?: (message: string) => void,
	signal?: AbortSignal
): Promise<InternalAgentResponse> {
	const { baseUrl, headers } = await getClientConfig(client);
	const { agents } = resolveAppConfig();
	const url = `${baseUrl}${aiPath(project, "internal/agents/chat")}`;

	const response = await cdfTaskRunner.schedule(async () => {
		const res = await fetch(url, {
			method: "POST",
			headers: {
				...headers,
				"Content-Type": "application/json",
				"cdf-version": agents.chatApiVersion,
			},
			body: JSON.stringify(payload),
			signal,
		});
		if (res.status === 429) {
			const retryAfter = res.headers.get("retry-after");
			const errBody = await res.text();
			throw new HttpError(
				429,
				{ error: { code: 429, message: errBody || "Too Many Requests" } },
				retryAfter !== null ? { "retry-after": retryAfter } : {}
			);
		}
		return res;
	});

	if (!response.ok) {
		const errBody = await response.text();
		const hint =
			response.status === 422
				? " Check that the agent external IDs in the RCA config node (inst_rca_app_config / rca_config) exist in this CDF project (deploy toolkit agents first)."
				: response.status === 401 || response.status === 403
					? " Confirm your user has agents:run on this agent (see README.md)."
					: "";
		throw new Error(
			`Agent chat API error: ${response.status} - ${errBody}${hint}`
		);
	}

	const contentType = response.headers.get("content-type") ?? "";
	if (
		contentType.includes("text/event-stream") ||
		contentType.includes("text/plain")
	) {
		return handleStreamingResponse(response, agentId, { onProgress });
	}

	return (await response.json()) as InternalAgentResponse;
}

function extractAgentText(raw: InternalAgentResponse): string {
	const message = raw.response?.messages?.[0];
	const text = message?.content?.text;
	return typeof text === "string" ? text : "";
}

/**
 * Sends a chat turn to a CDF agent with optional client-tool handling.
 * Auto-approves server-side tool confirmations.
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
		agentId,
		messages: [{ role: "user", content: { type: "text", text: userMessage } }],
		actions: toolSchemas,
		stream: true,
	};

	const maxMessagesPerTurn = resolveAppConfig().agents.maxMessagesPerTurn;

	for (let turn = 0; turn < maxMessagesPerTurn; turn++) {
		if (cursor) payload.cursor = cursor;

		const raw = await postInternalChat(
			client,
			client.project,
			payload,
			agentId,
			onProgress,
			signal
		);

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

		payload.agentId = agentId;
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
