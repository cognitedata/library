import { createMockCogniteClient } from "@/test-utils/mockClient";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { createCDFHelper, includeClientToolsInAgentPayload } from "./cdfHelper";

// Static utility import; stubbed to supply fixed API config and endpoints without network or env dependencies.
vi.mock("@/utils/api", () => ({
  CDF_API_VERSION: "alpha",
  MAX_MESSAGES_PER_TURN: 3,
  getClientConfig: () => ({
    baseUrl: "https://api.example",
    headers: { Authorization: "Bearer test" },
  }),
  buildAgentChatUrl: ({ project, baseUrl }: { project: string; baseUrl: string }) =>
    `${baseUrl}/projects/${project}/agents/chat`,
}));

const handleStreamingResponse = vi.hoisted(() => vi.fn());

// Static helper import; stubbed so the test can spy on and control SSE stream handling deterministically.
vi.mock("@/services/atlas-agent/sseStreaming", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/services/atlas-agent/sseStreaming")>();
  return {
    ...actual,
    handleStreamingResponse,
  };
});

describe("includeClientToolsInAgentPayload", () => {
  it("includes client tools on the first POST of a session", () => {
    expect(includeClientToolsInAgentPayload(false)).toBe(true);
  });

  it("includes client tools on every POST even after session registration", () => {
    expect(includeClientToolsInAgentPayload(true)).toBe(true);
  });
});

describe("CDFHelper", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("chatWithAgent returns text from JSON response", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            cursor: "cursor-1",
            messages: [{ role: "agent", content: { type: "text", text: "Hello from agent" } }],
          },
        }),
      })
    );

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    const response = await helper.chatWithAgent("agent-1", "Hi there");

    expect(response.text).toBe("Hello from agent");
    expect(response.response.cursor).toBe("cursor-1");
    vi.unstubAllGlobals();
  });

  it("sends the session cursor with the next message to the same agent", async () => {
    const fetchMock = vi.fn().mockResolvedValue({
      ok: true,
      headers: { get: () => "application/json" },
      json: async () => ({
        response: {
          type: "result",
          cursor: "cursor-1",
          messages: [{ role: "agent", content: { type: "text", text: "ok" } }],
        },
      }),
    });
    vi.stubGlobal("fetch", fetchMock);

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    await helper.chatWithAgent("agent-1", "first");
    const response = await helper.chatWithAgent("agent-1", "second");

    expect(response.text).toBe("ok");
    expect(JSON.parse(fetchMock.mock.calls[0][1].body).cursor).toBeUndefined();
    expect(JSON.parse(fetchMock.mock.calls[1][1].body).cursor).toBe("cursor-1");
    vi.unstubAllGlobals();
  });

  it("handles SSE streaming response in chatWithAgent", async () => {
    handleStreamingResponse.mockResolvedValueOnce({
      response: {
        type: "result",
        messages: [{ role: "agent", content: { type: "text", text: "Streamed reply" } }],
      },
    });

    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: true,
        headers: { get: () => "text/event-stream" },
      })
    );

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    const response = await helper.chatWithAgent("agent-1", "stream please");
    expect(handleStreamingResponse).toHaveBeenCalled();
    expect(response.text).toBe("Streamed reply");
    vi.unstubAllGlobals();
  });

  it("returns empty text when agent response has no messages", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            messages: [],
          },
        }),
      })
    );

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    const response = await helper.chatWithAgent("agent-1", "");
    expect(response.text).toBe("");
    vi.unstubAllGlobals();
  });

  it("throws with tool budget hint when chat API returns 500 with actions", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: false,
        status: 500,
        statusText: "Server Error",
        json: async () => ({ error: "too many tools" }),
      })
    );

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    await expect(helper.chatWithAgent("agent-1", "hello")).rejects.toThrow(/Agent chat API error/i);
    vi.unstubAllGlobals();
  });

  it("throws chat API error without tool budget hint on non-500 failures", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: false,
        status: 400,
        statusText: "Bad Request",
        json: async () => ({ error: "invalid payload" }),
      })
    );

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    await expect(helper.chatWithAgent("agent-1", "hello")).rejects.toThrow(
      /Agent chat API error: 400/
    );
    await expect(helper.chatWithAgent("agent-1", "hello")).rejects.not.toThrow(/client tool/i);
    vi.unstubAllGlobals();
  });

  it("handles text/plain streaming responses", async () => {
    handleStreamingResponse.mockResolvedValueOnce({
      response: {
        type: "result",
        messages: [{ role: "agent", content: { type: "text", text: "Plain stream" } }],
      },
    });

    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: true,
        headers: { get: () => "text/plain" },
      })
    );

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    const response = await helper.chatWithAgent("agent-1", "plain");
    expect(response.text).toBe("Plain stream");
    vi.unstubAllGlobals();
  });

  it("executes client tool action loop and returns final reply", async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            cursor: "cursor-action",
            messages: [
              {
                role: "agent",
                content: { type: "text", text: "running tool" },
                actions: [
                  {
                    type: "clientTool",
                    id: "action-1",
                    clientTool: {
                      name: "redirect_to_rca",
                      arguments: "{}",
                    },
                  },
                ],
              },
            ],
          },
        }),
      })
      .mockResolvedValueOnce({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            messages: [{ role: "agent", content: { type: "text", text: "All done" } }],
          },
        }),
      });
    vi.stubGlobal("fetch", fetchMock);

    const onProgress = vi.fn();
    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    const response = await helper.chatWithAgent("agent-1", "use tool", onProgress);

    expect(response.text).toBe("All done");
    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(onProgress).toHaveBeenCalledWith("Executing: redirect_to_rca");
    expect(fetchMock.mock.calls[1][1].body).toContain(
      'Client tool \\"redirect_to_rca\\" is not available in this app.'
    );
    vi.unstubAllGlobals();
  });

  it("uses routeClientTool when provided and falls back when it returns null", async () => {
    const routeClientTool = vi
      .fn()
      .mockResolvedValueOnce({ ok: true, text: "routed result", data: [{ chart: 1 }] })
      .mockResolvedValueOnce(null);

    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            messages: [
              {
                role: "agent",
                content: { type: "text", text: "tool" },
                actions: [
                  {
                    type: "clientTool",
                    id: "routed-1",
                    clientTool: { name: "custom_tool", arguments: "{}" },
                  },
                ],
              },
            ],
          },
        }),
      })
      .mockResolvedValueOnce({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            messages: [{ role: "agent", content: { type: "text", text: "routed done" } }],
          },
        }),
      })
      .mockResolvedValueOnce({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            messages: [
              {
                role: "agent",
                content: { type: "text", text: "fallback" },
                actions: [
                  {
                    type: "clientTool",
                    id: "fallback-1",
                    clientTool: { name: "redirect_to_work_package", arguments: "{not-json" },
                  },
                ],
              },
            ],
          },
        }),
      })
      .mockResolvedValueOnce({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            messages: [{ role: "agent", content: { type: "text", text: "fallback done" } }],
          },
        }),
      });
    vi.stubGlobal("fetch", fetchMock);

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a", { routeClientTool });

    const routed = await helper.chatWithAgent("agent-1", "route me");
    expect(routed.text).toBe("routed done");
    expect(routeClientTool).toHaveBeenCalledWith("custom_tool", {}, expect.any(Object));
    expect(fetchMock.mock.calls[1][1].body).toContain("routed result");

    const fallback = await helper.chatWithAgent("agent-1", "fallback me");
    expect(fallback.text).toBe("fallback done");
    expect(fetchMock.mock.calls[3][1].body).toContain("is not available in this app.");
    vi.unstubAllGlobals();
  });

  it("answers toolConfirmation actions and returns the follow-up reply", async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            messages: [
              {
                role: "agent",
                content: { type: "text", text: "confirm" },
                reasoning: [{ type: "tool_call", name: "Query" }],
                actions: [{ type: "toolConfirmation", actionId: "confirm-1" }],
              },
            ],
          },
        }),
      })
      .mockResolvedValueOnce({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            messages: [{ role: "agent", content: { type: "text", text: "confirmed" } }],
          },
        }),
      });
    vi.stubGlobal("fetch", fetchMock);

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    const response = await helper.chatWithAgent("agent-1", "confirm tool");
    expect(response.text).toBe("confirmed");
    expect(fetchMock).toHaveBeenCalledTimes(2);
    vi.unstubAllGlobals();
  });

  it("rethrows errors thrown by a client tool", async () => {
    const routeClientTool = vi.fn().mockRejectedValue(new Error("tool blew up"));

    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            messages: [
              {
                role: "agent",
                content: { type: "text", text: "fail" },
                actions: [
                  {
                    type: "clientTool",
                    id: "err-1",
                    clientTool: { name: "custom_fail", arguments: "{}" },
                  },
                ],
              },
            ],
          },
        }),
      })
    );

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a", { routeClientTool });
    await expect(helper.chatWithAgent("agent-1", "boom")).rejects.toThrow("tool blew up");
    vi.unstubAllGlobals();
  });

  it("throws on unexpected response type", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: { type: "error", messages: [] },
        }),
      })
    );

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    await expect(helper.chatWithAgent("agent-1", "bad type")).rejects.toThrow(
      /Unexpected response type/
    );
    vi.unstubAllGlobals();
  });

  it("throws when max messages per turn is exceeded", async () => {
    const actionResponse = {
      ok: true,
      headers: { get: () => "application/json" },
      json: async () => ({
        response: {
          type: "result",
          cursor: "loop",
          messages: [
            {
              role: "agent",
              content: { type: "text", text: "loop" },
              actions: [
                {
                  type: "clientTool",
                  id: "loop-action",
                  clientTool: { name: "redirect_to_rca", arguments: "{}" },
                },
              ],
            },
          ],
        },
      }),
    };

    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(actionResponse));

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    await expect(helper.chatWithAgent("agent-1", "loop forever")).rejects.toThrow(
      /Max messages per turn/
    );
    vi.unstubAllGlobals();
  });

  it("invokes onChunk callback for streaming chat", async () => {
    handleStreamingResponse.mockImplementationOnce(async (_response, _agentId, callbacks) => {
      callbacks.onChunk?.("partial ");
      callbacks.onChunk?.("text");
      return {
        response: {
          type: "result",
          messages: [{ role: "agent", content: { type: "text", text: "partial text" } }],
        },
      };
    });

    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: true,
        headers: { get: () => "text/event-stream" },
      })
    );

    const onChunk = vi.fn();
    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    await helper.chatWithAgent("agent-1", "stream", undefined, undefined, onChunk);
    expect(onChunk).toHaveBeenCalledWith("partial ");
    vi.unstubAllGlobals();
  });

  it("returns early when actions produce no followups", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            messages: [
              {
                role: "agent",
                content: { type: "text", text: "noop action" },
                actions: [{ type: "unknownAction", id: "noop-1" }],
              },
            ],
          },
        }),
      })
    );

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    const response = await helper.chatWithAgent("agent-1", "noop");
    expect(response.text).toBe("noop action");
    vi.unstubAllGlobals();
  });

  it("handles chat API error when error body is not JSON", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: false,
        status: 503,
        statusText: "Unavailable",
        json: async () => {
          throw new Error("not json");
        },
      })
    );

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    await expect(helper.chatWithAgent("agent-1", "fail")).rejects.toThrow(
      /Agent chat API error: 503/
    );
    vi.unstubAllGlobals();
  });

  it("includes client tools on first chat payload", async () => {
    const fetchMock = vi.fn().mockResolvedValue({
      ok: true,
      headers: { get: () => "application/json" },
      json: async () => ({
        response: {
          type: "result",
          messages: [{ role: "agent", content: { type: "text", text: "first" } }],
        },
      }),
    });
    vi.stubGlobal("fetch", fetchMock);

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    await helper.chatWithAgent("agent-1", "first turn");
    const body = JSON.parse((fetchMock.mock.calls[0]?.[1] as { body: string }).body);
    expect(Array.isArray(body.actions)).toBe(true);
    vi.unstubAllGlobals();
  });

  it("executes read-only client tools in parallel within one turn", async () => {
    const routeClientTool = vi
      .fn()
      .mockResolvedValueOnce({ ok: true, text: "ctx" })
      .mockResolvedValueOnce({ ok: true, text: "ts" });

    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            messages: [
              {
                role: "agent",
                content: { type: "text", text: "parallel" },
                actions: [
                  {
                    type: "clientTool",
                    id: "read-1",
                    clientTool: { name: "get_blueprint_context", arguments: "{}" },
                  },
                  {
                    type: "clientTool",
                    id: "read-2",
                    clientTool: { name: "get_timeseries_values", arguments: "{}" },
                  },
                ],
              },
            ],
          },
        }),
      })
      .mockResolvedValueOnce({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            messages: [{ role: "agent", content: { type: "text", text: "done" } }],
          },
        }),
      });
    vi.stubGlobal("fetch", fetchMock);

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a", { routeClientTool });
    const response = await helper.chatWithAgent("agent-1", "parallel tools");

    expect(response.text).toBe("done");
    expect(routeClientTool).toHaveBeenCalledTimes(2);
    vi.unstubAllGlobals();
  });

  it("handles non-streaming JSON agent responses without content-type header", async () => {
    const fetchMock = vi.fn().mockResolvedValue({
      ok: true,
      headers: { get: () => null },
      json: async () => ({
        response: {
          type: "result",
          messages: [{ role: "agent", content: { type: "text", text: "plain json" } }],
        },
      }),
    });
    vi.stubGlobal("fetch", fetchMock);

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a");
    const response = await helper.chatWithAgent("agent-1", "hello");

    expect(response.text).toBe("plain json");
    vi.unstubAllGlobals();
  });

  it("uses object arguments when client tool arguments are not a JSON string", async () => {
    const routeClientTool = vi.fn().mockResolvedValue({ content: "ok", structuredData: null });
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            messages: [
              {
                role: "agent",
                content: { type: "text", text: "tool" },
                actions: [
                  {
                    type: "clientTool",
                    id: "obj-args",
                    clientTool: { name: "custom_tool", arguments: { limit: 5 } },
                  },
                ],
              },
            ],
          },
        }),
      })
      .mockResolvedValueOnce({
        ok: true,
        headers: { get: () => "application/json" },
        json: async () => ({
          response: {
            type: "result",
            messages: [{ role: "agent", content: { type: "text", text: "done" } }],
          },
        }),
      });
    vi.stubGlobal("fetch", fetchMock);

    const client = createMockCogniteClient({ project: "proj-a" });
    const helper = createCDFHelper(client, "proj-a", { routeClientTool });
    const response = await helper.chatWithAgent("agent-1", "object args");

    expect(response.text).toBe("done");
    expect(routeClientTool).toHaveBeenCalledWith(
      "custom_tool",
      { limit: 5 },
      expect.objectContaining({ id: "obj-args" })
    );
    vi.unstubAllGlobals();
  });
});
