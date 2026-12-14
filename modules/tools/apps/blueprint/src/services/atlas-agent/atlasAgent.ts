/**
 * Atlas Agent Service - Handles communication with Cognite AI agents
 *
 * Following patterns from:
 * - learning/react/manage-agent-sessions.md
 * - learning/endpoints/call-agent-api-with-sse.md
 */

import type { CogniteClient } from "@cognite/sdk";
import { type CDFHelper, type CDFHelperClientToolOptions, createCDFHelper } from "./cdfHelper";

interface AgentSessionResponse {
  agentId: string;
  response: {
    type: "result";
    cursor?: string;
    messages: Array<{ role: "agent"; content: { type: "text"; text: string } }>;
  };
}

/**
 * Service for interacting with Atlas AI agents
 */
export class AtlasAgentService {
  private readonly agentId: string;
  private readonly cdfHelper: CDFHelper;

  constructor(sdk: CogniteClient, agentId: string, clientToolOptions?: CDFHelperClientToolOptions) {
    this.agentId = agentId;
    this.cdfHelper = createCDFHelper(sdk, sdk.project, clientToolOptions);
  }

  /**
   * Sends a message and runs the client tool loop until the agent replies
   */
  async sendMessageStreaming(
    message: string,
    cursor?: string,
    onProgress?: (progress: string) => void,
    onChunk?: (chunk: string) => void
  ): Promise<AgentSessionResponse> {
    try {
      onProgress?.("Agent thinking");
      const response = await this.cdfHelper.chatWithAgent(
        this.agentId,
        message,
        onProgress,
        cursor,
        onChunk
      );
      return {
        agentId: this.agentId,
        response: {
          type: "result",
          cursor: response.response.cursor,
          messages: response.response.messages.map((msg) => ({
            role: "agent",
            content: { type: "text", text: msg.content.text },
          })),
        },
      };
    } catch (error) {
      throw new Error(
        `Failed to chat with agent: ${error instanceof Error ? error.message : "Unknown error"}`
      );
    }
  }
}
