/**
 * CDF Helper - Agent session management and communication
 *
 * Provides a simplified interface for communicating with Cognite AI agents.
 * Handles session management, cursor tracking, and action loops.
 *
 * Tool execution logic is in: ./toolHandlers.ts
 * SSE streaming logic is in: ./sseStreaming.ts
 *
 * Following patterns from:
 * - learning/endpoints/call-agent-api-with-sse.md
 * - learning/endpoints/handle-agent-action-loops.md
 * - learning/react/manage-agent-sessions.md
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

// ============================================================================
// Constants
// ============================================================================

/** Client tools that only read data — safe to run concurrently in one agent turn. */
const READ_ONLY_CLIENT_TOOL_NAMES = new Set([
  "get_blueprint_context",
  "get_timeseries_values",
  "get_view_properties",
  "get_blueprint_report_data",
  "get_canvas_asset_groups",
  "get_comment_threads",
  "query_canvas_asset_properties",
  "get_canvas_scoped_resource_ids",
  "evaluate_rule_group",
  "query_rule_group_intersection",
]);

const log = createLogger("agent");

/** Shown when Atlas needs a user session for one of its own tools and none can be made. */
export const USER_SESSION_FAILED_MESSAGE =
  "Atlas needs to query data as you, but a CDF session couldn't be created. Ask an admin for the Sessions create capability.";

// ============================================================================
// Types
// ============================================================================

/** Optional Blueprint (or other) client tools merged into agent `actions` and first in the tool router. */
export type CDFHelperClientToolOptions = {
  extraClientTools?: ClientTool[];
  /** Return null when the tool is not handled; the agent is then told it is unavailable. */
  routeClientTool?: (
    toolName: string,
    args: Record<string, unknown>,
    act: Record<string, unknown>
  ) => Promise<ToolExecutionResult | null> | ToolExecutionResult | null;
};

type ChatResponse = {
  agentId: string;
  response: {
    cursor?: string;
    messages: Array<{ content: { text: string }; role: string }>;
    type: string;
  };
  text: string;
};

// ============================================================================
// Client tool registration (session-scoped)
// ============================================================================

/**
 * Client tool schemas are sent on every POST so the agent has tool definitions
 * available throughout the session, not just on the first message.
 */
export function includeClientToolsInAgentPayload(
  _clientToolsRegisteredInSession: boolean
): boolean {
  return true;
}

// ============================================================================
// Reply selection
// ============================================================================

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

/** Tool result sizes for one chat turn, logged when a reply comes back without text. */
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

// ============================================================================
// Custom Agent Session
// ============================================================================

/**
 * Handles action loops for clientTool/toolConfirmation during agent conversations
 */
class CustomAgentSession {
  private cursor?: string;
  /** Set after the first successful POST that registered client tools for this session. */
  private clientToolsRegisteredInSession = false;
  private readonly client: CogniteClient;
  private readonly project: string;
  private readonly agentId: string;
  private readonly clientTools: ClientTool[];
  private readonly routeClientTool?: CDFHelperClientToolOptions["routeClientTool"];

  constructor(
    client: CogniteClient,
    project: string,
    agentId: string,
    clientToolOptions?: CDFHelperClientToolOptions
  ) {
    this.client = client;
    this.project = project;
    this.agentId = agentId;
    this.clientTools = clientToolOptions?.extraClientTools ?? [];
    this.routeClientTool = clientToolOptions?.routeClientTool;
  }

  setCursor(cursor: string): void {
    this.cursor = cursor;
  }

  getCursor(): string | undefined {
    return this.cursor;
  }

  private attachClientToolsIfNeeded(payload: Record<string, unknown>): boolean {
    if (!includeClientToolsInAgentPayload(this.clientToolsRegisteredInSession)) {
      return false;
    }
    payload.actions = this.clientTools;
    return true;
  }

  private markClientToolsRegistered(includedInPayload: boolean): void {
    if (includedInPayload) {
      this.clientToolsRegisteredInSession = true;
    }
  }

  /**
   * Posts a message to the internal chat API
   */
  private async postInternalChat(
    payload: Record<string, unknown>,
    onProgress?: (progress: string) => void,
    onChunk?: (chunk: string) => void
  ): Promise<InternalAgentResponse> {
    const { baseUrl, headers } = getClientConfig(this.client);
    const url = buildAgentChatUrl({ project: this.project, baseUrl });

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
      return handleStreamingResponse(response, this.agentId, {
        onProgress,
        onChunk,
      });
    }

    return await response.json();
  }

  /**
   * A server tool (such as the agent's data query) runs as the user: Atlas asks for a
   * `userSession` and gets the nonce of a CDF session made from the user's own token.
   */
  private async createUserSessionNonce(): Promise<string> {
    try {
      const [session] = await this.client.sessions.create([{ tokenExchange: true }]);
      if (session?.nonce) return session.nonce;
    } catch (error) {
      log.warn("Couldn't create a CDF session for an Atlas tool", error);
    }
    throw new Error(USER_SESSION_FAILED_MESSAGE);
  }

  /**
   * Executes one turn of conversation, handling actions
   */
  async chat(
    userMessage: string,
    onProgress?: (progress: string) => void,
    onChunk?: (chunk: string) => void
  ): Promise<{ reply: Record<string, unknown> | null; raw: InternalAgentResponse }> {
    const payload: Record<string, unknown> = {
      agentId: this.agentId,
      messages: [{ role: "user", content: { type: "text", text: userMessage } }],
      stream: true,
      ...(this.cursor && { cursor: this.cursor }),
    };
    let clientToolsIncluded = this.attachClientToolsIfNeeded(payload);
    const toolResults: ClientToolResultSize[] = [];

    const finish = (
      raw: InternalAgentResponse,
      turns: number
    ): { reply: Record<string, unknown> | null; raw: InternalAgentResponse } => {
      const reply = pickAgentReplyMessage(raw.response?.messages);
      if (!reply) {
        log.warn("Atlas replied without any text", describeAgentReply(raw, toolResults, turns));
      }
      return { reply: reply as Record<string, unknown> | null, raw };
    };

    for (let turn = 0; turn < MAX_MESSAGES_PER_TURN; turn++) {
      const raw = await this.postInternalChat(payload, onProgress, onChunk);
      this.markClientToolsRegistered(clientToolsIncluded);
      const response = raw.response || {};

      if (response.type !== "result") {
        throw new Error(`Unexpected response type: ${response.type}`);
      }

      if (response.cursor) {
        this.cursor = response.cursor;
      }

      const actions = extractAllActions(raw);

      if (actions.length === 0) {
        return finish(raw, turn + 1);
      }

      const followups: Array<Record<string, unknown>> = [];

      const execClientTool = async (act: Record<string, unknown>): Promise<ToolExecutionResult> => {
        const clientTool = (act.clientTool as Record<string, unknown>) || {};
        const argsStr = clientTool.arguments || "{}";
        let args: Record<string, unknown>;
        try {
          args =
            typeof argsStr === "string"
              ? JSON.parse(argsStr as string)
              : (argsStr as Record<string, unknown>) || {};
        } catch {
          args = {};
        }
        const toolName = String(
          (act.clientTool as Record<string, unknown>)?.name || "unknown_tool"
        );
        if (this.routeClientTool) {
          const routed = await this.routeClientTool(toolName, args, act);
          if (routed) return routed;
        }
        return unavailableClientToolResult(toolName);
      };

      const clientToolIndices: number[] = [];
      for (let ai = 0; ai < actions.length; ai++) {
        if (String(actions[ai].type || "").trim() === "clientTool") clientToolIndices.push(ai);
      }

      const parallelIndices = clientToolIndices.filter((ai) => {
        const act = actions[ai];
        const toolName = String(
          (act.clientTool as Record<string, unknown>)?.name || "unknown_tool"
        );
        return READ_ONLY_CLIENT_TOOL_NAMES.has(toolName);
      });

      const clientExecByIndex = new Map<number, ToolExecutionResult>();

      const runClientToolAtIndex = async (ai: number): Promise<void> => {
        const act = actions[ai];
        const toolName = String(
          (act.clientTool as Record<string, unknown>)?.name || "unknown_tool"
        );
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
          const nonce = await this.createUserSessionNonce();
          followups.push(createActionReplyMessage("userSession", actionId, undefined, nonce));
        }
      }

      if (followups.length === 0) {
        return finish(raw, turn + 1);
      }

      payload.agentId = this.agentId;
      payload.cursor = this.cursor;
      payload.messages = followups;
      payload.actions = undefined;
      clientToolsIncluded = this.attachClientToolsIfNeeded(payload);
    }

    throw new Error(`Max messages per turn reached (${MAX_MESSAGES_PER_TURN})`);
  }
}

// ============================================================================
// CDF Helper Class
// ============================================================================

/**
 * CDF Helper - convenience wrapper for Cognite API calls
 *
 * Manages agent sessions and provides a simple interface for chat interactions.
 */
export class CDFHelper {
  private readonly client: CogniteClient;
  private readonly project: string;
  private readonly clientToolOptions?: CDFHelperClientToolOptions;
  private readonly sessions: Map<string, CustomAgentSession> = new Map();

  constructor(
    client: CogniteClient,
    project: string,
    clientToolOptions?: CDFHelperClientToolOptions
  ) {
    this.client = client;
    this.project = project;
    this.clientToolOptions = clientToolOptions;
  }

  /**
   * Gets or creates a session for an agent (maintains cursor across messages)
   */
  private getSession(agentExternalId: string, initialCursor?: string): CustomAgentSession {
    let session = this.sessions.get(agentExternalId);

    if (!session) {
      session = new CustomAgentSession(
        this.client,
        this.project,
        agentExternalId,
        this.clientToolOptions
      );
      this.sessions.set(agentExternalId, session);
    }

    if (initialCursor && session.getCursor() !== initialCursor) {
      session.setCursor(initialCursor);
    }

    return session;
  }

  /**
   * Chats with an AI agent using the internal API with action loop handling
   */
  async chatWithAgent(
    agentExternalId: string,
    userText: string,
    onProgress?: (progress: string) => void,
    cursor?: string,
    onChunk?: (chunk: string) => void
  ): Promise<ChatResponse> {
    const session = this.getSession(agentExternalId, cursor);
    const { reply, raw } = await session.chat(userText, onProgress, onChunk);

    return {
      agentId: agentExternalId,
      response: {
        cursor: raw.response?.cursor,
        messages: reply ? [reply as { content: { text: string }; role: string }] : [],
        type: "result",
      },
      text: (reply as Record<string, { text: string }>)?.content?.text || "",
    };
  }
}

// ============================================================================
// Factory Function
// ============================================================================

/**
 * Creates a CDFHelper instance
 */
export function createCDFHelper(
  client: CogniteClient,
  project: string,
  clientToolOptions?: CDFHelperClientToolOptions
): CDFHelper {
  return new CDFHelper(client, project, clientToolOptions);
}
