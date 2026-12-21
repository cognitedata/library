/**
 * CDF Helper - Agent communication and client tool action loop.
 *
 * @module cdfHelper
 */

import {
  CDF_API_VERSION,
  MAX_MESSAGES_PER_TURN,
  buildAgentChatUrl,
  getClientConfig,
} from "@/utils/api";
import { createLogger } from "@/utils/logger";
import type { CogniteClient } from "@cognite/sdk";
import type { ClientTool } from "./agentTools";
import {
  type InternalAgentResponse,
  createActionReplyMessage,
  extractAllActions,
  handleStreamingResponse,
} from "./sseStreaming";
import { type ToolExecutionResult, unavailableClientToolResult } from "./toolHandlers";

/** Client tools that only read data — safe to run concurrently in one agent turn. */
const READ_ONLY_CLIENT_TOOL_NAMES = new Set([
  "get_blueprint_context",
  "get_timeseries_values",
  "get_view_properties",
  "get_blueprint_report_data",
  "get_canvas_asset_groups",
  "get_comment_threads",
  "evaluate_rule_group",
  "query_rule_group_intersection",
]);

const log = createLogger("agent");

/** Shown when Atlas needs a user session for one of its own tools and none can be made. */
export const USER_SESSION_FAILED_MESSAGE =
  "Atlas needs to query data as you, but a CDF session couldn't be created. Ask an admin for the Sessions create capability.";

export type RouteClientTool = (
  toolName: string,
  args: Record<string, unknown>,
  act: Record<string, unknown>
) => Promise<ToolExecutionResult | null> | ToolExecutionResult | null;

export type RunAgentTurnOptions = {
  client: CogniteClient;
  project?: string;
  agentId: string;
  userMessage: string;
  cursor?: string;
  onProgress?: (progress: string) => void;
  extraClientTools?: ClientTool[];
  routeClientTool?: RouteClientTool;
};

export type AgentTurnResult = {
  text: string;
  cursor?: string;
  raw: InternalAgentResponse;
};

type ReplyMessage = InternalAgentResponse["response"]["messages"][number];

function messageText(message: ReplyMessage | undefined): string {
  const text = message?.content?.text;
  return typeof text === "string" ? text : "";
}

/**
 * The message that carries the agent's answer: the last one with text. Atlas can put an
 * action or tool message first, so `messages[0]` alone may have no text at all.
 */
export function pickAgentReplyMessage(messages: ReplyMessage[] | undefined): ReplyMessage | null {
  const list = messages ?? [];
  for (let i = list.length - 1; i >= 0; i--) {
    if (messageText(list[i]).trim()) return list[i];
  }
  return null;
}

type ClientToolResultSize = { tool: string; ok: boolean; chars: number };

/** Shape of a reply (never its content), for the "no text" log line. */
export function describeAgentReply(
  raw: InternalAgentResponse,
  toolResults: ClientToolResultSize[],
  turns: number
): Record<string, unknown> {
  const messages = raw.response?.messages ?? [];
  return {
    turns,
    messages: messages.map((m) => ({
      role: m.role,
      textLength: messageText(m).length,
      actionTypes: (m.actions ?? []).map((a) => String(a.type ?? "")),
    })),
    toolResults,
  };
}

async function postInternalChat(
  client: CogniteClient,
  project: string,
  agentId: string,
  payload: Record<string, unknown>,
  onProgress?: (progress: string) => void
): Promise<InternalAgentResponse> {
  const { baseUrl, headers } = getClientConfig(client);
  const url = buildAgentChatUrl({ project, baseUrl });

  // Native fetch required: agent chat streams SSE (text/event-stream); Cognite SDK has no SSE API.
  const response = await fetch(url, {
    method: "POST",
    headers: {
      ...headers,
      "Content-Type": "application/json",
      "cdf-version": CDF_API_VERSION,
    },
    body: JSON.stringify(payload),
  });

  if (!response.ok) {
    const errorData = await response.json().catch(() => ({}));
    const clientToolCount = Array.isArray(payload.actions) ? payload.actions.length : 0;
    const toolBudgetHint =
      response.status === 500 && clientToolCount > 0
        ? ` App registered ${clientToolCount} client tool(s) on this request; Atlas allows ~15 tools total per session (client + server tools on the agent). Register fewer client tools for this session or reduce server tools on the CDF agent.`
        : "";
    throw new Error(
      `Agent chat API error: ${response.status}${toolBudgetHint} - ${JSON.stringify(errorData)}`
    );
  }

  const contentType = response.headers.get("content-type") || "";
  if (contentType.includes("text/event-stream") || contentType.includes("text/plain")) {
    return handleStreamingResponse(response, agentId, { onProgress });
  }
  return await response.json();
}

async function createUserSessionNonce(client: CogniteClient): Promise<string> {
  try {
    const [session] = await client.sessions.create([{ tokenExchange: true }]);
    if (session?.nonce) return session.nonce;
  } catch (error) {
    log.warn("Couldn't create a CDF session for an Atlas tool", error);
  }
  throw new Error(USER_SESSION_FAILED_MESSAGE);
}

/**
 * Executes one turn of Atlas agent conversation, running the client-tool action loop until
 * the agent produces a final reply.
 */
export async function runAgentTurn(options: RunAgentTurnOptions): Promise<AgentTurnResult> {
  const {
    client,
    project = client.project,
    agentId,
    userMessage,
    onProgress,
    extraClientTools = [],
    routeClientTool,
  } = options;
  let cursor = options.cursor;

  onProgress?.("Agent thinking");

  const payload: Record<string, unknown> = {
    agentId,
    messages: [{ role: "user", content: { type: "text", text: userMessage } }],
    stream: true,
    actions: extraClientTools,
    ...(cursor && { cursor }),
  };
  const toolResults: ClientToolResultSize[] = [];

  const finish = (raw: InternalAgentResponse, turns: number): AgentTurnResult => {
    const reply = pickAgentReplyMessage(raw.response?.messages);
    if (!reply) {
      log.warn("Atlas replied without any text", describeAgentReply(raw, toolResults, turns));
    }
    return {
      text: messageText(reply ?? undefined),
      cursor: raw.response?.cursor ?? cursor,
      raw,
    };
  };

  for (let turn = 0; turn < MAX_MESSAGES_PER_TURN; turn++) {
    const raw = await postInternalChat(client, project, agentId, payload, onProgress);
    const response = raw.response || {};

    if (response.type !== "result") {
      throw new Error(`Unexpected response type: ${response.type}`);
    }

    if (response.cursor) {
      cursor = response.cursor;
    }

    const actions = extractAllActions(raw);
    if (actions.length === 0) {
      return finish(raw, turn + 1);
    }

    const execClientTool = async (act: Record<string, unknown>): Promise<ToolExecutionResult> => {
      const clientTool = (act.clientTool as Record<string, unknown>) || {};
      const argsStr = clientTool.arguments || "{}";
      let args: Record<string, unknown>;
      try {
        args =
          typeof argsStr === "string"
            ? JSON.parse(argsStr)
            : (argsStr as Record<string, unknown>) || {};
      } catch {
        args = {};
      }
      const toolName = String(clientTool.name || "unknown_tool");
      if (routeClientTool) {
        const routed = await routeClientTool(toolName, args, act);
        if (routed) return routed;
      }
      return unavailableClientToolResult(toolName);
    };

    const clientToolIndices: number[] = [];
    for (let ai = 0; ai < actions.length; ai++) {
      if (String(actions[ai].type || "").trim() === "clientTool") clientToolIndices.push(ai);
    }

    const parallelIndices = clientToolIndices.filter((ai) => {
      const toolName = String(
        (actions[ai].clientTool as Record<string, unknown>)?.name || "unknown_tool"
      );
      return READ_ONLY_CLIENT_TOOL_NAMES.has(toolName);
    });

    const clientExecByIndex = new Map<number, ToolExecutionResult>();
    const runClientToolAtIndex = async (ai: number): Promise<void> => {
      const act = actions[ai];
      const toolName = String((act.clientTool as Record<string, unknown>)?.name || "unknown_tool");
      onProgress?.(`Executing: ${toolName}`);
      const result = await execClientTool(act);
      toolResults.push({ tool: toolName, ok: result.ok, chars: result.text?.length ?? 0 });
      clientExecByIndex.set(ai, result);
    };

    await Promise.all(parallelIndices.map((ai) => runClientToolAtIndex(ai)));
    for (const ai of clientToolIndices) {
      if (parallelIndices.includes(ai)) continue;
      await runClientToolAtIndex(ai);
    }

    const followups: Array<Record<string, unknown>> = [];
    for (let ai = 0; ai < actions.length; ai++) {
      const act = actions[ai];
      const actionType = String(act.type || "").trim();
      const actionId = String(act.id || act.actionId || "");

      if (actionType === "clientTool") {
        const execResult = clientExecByIndex.get(ai);
        if (!execResult) continue;
        followups.push(createActionReplyMessage("clientTool", actionId, execResult.text));
      } else if (actionType === "toolConfirmation") {
        followups.push(createActionReplyMessage("toolConfirmation", actionId));
      } else if (actionType === "userSession") {
        onProgress?.("Agent querying data");
        const nonce = await createUserSessionNonce(client);
        followups.push(createActionReplyMessage("userSession", actionId, undefined, nonce));
      }
    }

    if (followups.length === 0) {
      return finish(raw, turn + 1);
    }

    payload.agentId = agentId;
    payload.cursor = cursor;
    payload.messages = followups;
    payload.actions = extraClientTools;
  }

  throw new Error(`Max messages per turn reached (${MAX_MESSAGES_PER_TURN})`);
}
