import { describe, expect, it, vi } from "vitest";
import {
  type InternalAgentResponse,
  createActionReplyMessage,
  extractAllActions,
  handleStreamingResponse,
} from "./sseStreaming";

function createSSEResponse(chunks: string[]): Response {
  const encoder = new TextEncoder();
  let index = 0;

  const stream = new ReadableStream<Uint8Array>({
    pull(controller) {
      if (index >= chunks.length) {
        controller.close();
        return;
      }
      controller.enqueue(encoder.encode(chunks[index]));
      index += 1;
    },
  });

  return new Response(stream, {
    headers: { "Content-Type": "text/event-stream" },
  });
}

describe("handleStreamingResponse", () => {
  it("parses progress, chunk, and result events from SSE stream", async () => {
    const onProgress = vi.fn();
    const onChunk = vi.fn();

    const sseBody = [
      'data: {"response":{"type":"progress","content":"Thinking"}}\n',
      'data: {"response":{"type":"responseChunk","content":"Hello"}}\n',
      'data: {"agentId":"agent-1","agentExternalId":"ext-1","response":{"type":"result","cursor":"c1","messages":[{"content":{"type":"text","text":"Hello world"},"role":"agent"}]}}\n',
      "data: [DONE]\n",
    ];

    const response = createSSEResponse(sseBody);
    const result = await handleStreamingResponse(response, "fallback-agent", {
      onProgress,
      onChunk,
    });

    expect(onProgress).toHaveBeenCalledWith("Thinking");
    expect(onChunk).toHaveBeenCalledWith("Hello");
    expect(result).toEqual({
      agentId: "agent-1",
      agentExternalId: "ext-1",
      response: {
        type: "result",
        cursor: "c1",
        messages: [
          {
            content: { type: "text", text: "Hello world" },
            role: "agent",
          },
        ],
      },
    });
  });

  it("buffers partial lines across chunks", async () => {
    const sseBody = [
      'data: {"response":{"type":"progress","content":"Part',
      'ial"}}\n',
      'data: {"response":{"type":"result","messages":[{"content":{"type":"text","text":"Done"},"role":"agent"}]}}\n',
    ];

    const onProgress = vi.fn();
    const response = createSSEResponse(sseBody);
    const result = await handleStreamingResponse(response, "agent-2", { onProgress });

    expect(onProgress).toHaveBeenCalledWith("Partial");
    expect(result.agentId).toBe("agent-2");
    expect(result.response.messages[0]?.content.text).toBe("Done");
  });

  it("throws when response body is not readable", async () => {
    const response = new Response(null);

    await expect(handleStreamingResponse(response, "agent-1")).rejects.toThrow(
      "Response body is not readable"
    );
  });

  it("throws when no result event is received", async () => {
    const response = createSSEResponse([
      'data: {"response":{"type":"progress","content":"Only progress"}}\n',
    ]);

    await expect(handleStreamingResponse(response, "agent-1")).rejects.toThrow(
      "No result response received from streaming API"
    );
  });

  it("skips invalid JSON lines", async () => {
    const response = createSSEResponse([
      "data: not-json\n",
      'data: {"response":{"type":"result","messages":[{"content":{"type":"text","text":"ok"},"role":"agent"}]}}\n',
    ]);

    const result = await handleStreamingResponse(response, "agent-1");
    expect(result.response.messages[0]?.content.text).toBe("ok");
  });
});

describe("extractAllActions", () => {
  it("collects actions from all messages", () => {
    const rawResponse: InternalAgentResponse = {
      agentId: "a1",
      agentExternalId: "a1",
      response: {
        type: "result",
        messages: [
          {
            content: { type: "text", text: "hi" },
            role: "agent",
            actions: [{ type: "clientTool", actionId: "act-1" }],
          },
          {
            content: { type: "text", text: "more" },
            role: "agent",
            actions: [{ type: "toolConfirmation", actionId: "act-2" }],
          },
        ],
      },
    };

    expect(extractAllActions(rawResponse)).toEqual([
      { type: "clientTool", actionId: "act-1" },
      { type: "toolConfirmation", actionId: "act-2" },
    ]);
  });

  it("returns empty array when action extraction fails", () => {
    const broken = { response: null } as unknown as InternalAgentResponse;
    expect(extractAllActions(broken)).toEqual([]);
  });
});

describe("createActionReplyMessage", () => {
  it("creates clientTool reply", () => {
    expect(createActionReplyMessage("clientTool", "act-1", "result text")).toEqual({
      role: "action",
      type: "clientTool",
      actionId: "act-1",
      content: { type: "text", text: "result text" },
      data: [],
    });
  });

  it("creates userSession reply with the session nonce", () => {
    expect(createActionReplyMessage("userSession", "act-3", undefined, "nonce-1")).toEqual({
      role: "action",
      type: "userSession",
      actionId: "act-3",
      nonce: "nonce-1",
    });
  });

  it("creates toolConfirmation reply", () => {
    expect(createActionReplyMessage("toolConfirmation", "act-2")).toEqual({
      role: "action",
      type: "toolConfirmation",
      actionId: "act-2",
      status: "ALLOW",
    });
  });

  it("returns empty object for unknown action types", () => {
    expect(createActionReplyMessage("unknown", "act-3")).toEqual({});
  });
});
