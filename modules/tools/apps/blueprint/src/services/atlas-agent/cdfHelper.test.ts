import { createMockCogniteClient } from "@/test-utils/mockClient";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { runAgentTurn } from "./cdfHelper";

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

vi.mock("@/services/atlas-agent/sseStreaming", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/services/atlas-agent/sseStreaming")>();
  return { ...actual, handleStreamingResponse };
});

describe("runAgentTurn", () => {
  beforeEach(() => vi.restoreAllMocks());

  it("returns cursor from response and sends cursor on subsequent turns", async () => {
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
    const first = await runAgentTurn({ client, agentId: "agent-1", userMessage: "first" });
    const second = await runAgentTurn({
      client,
      agentId: "agent-1",
      userMessage: "second",
      cursor: first.cursor,
    });

    expect(second.text).toBe("ok");
    expect(JSON.parse(fetchMock.mock.calls[0][1].body).cursor).toBeUndefined();
    expect(JSON.parse(fetchMock.mock.calls[1][1].body).cursor).toBe("cursor-1");
    vi.unstubAllGlobals();
  });

  it("handles SSE streaming response", async () => {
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
        body: new ReadableStream(),
      })
    );

    const client = createMockCogniteClient({ project: "proj-a" });
    const response = await runAgentTurn({ client, agentId: "agent-1", userMessage: "stream" });
    expect(response.text).toBe("Streamed reply");
    vi.unstubAllGlobals();
  });
});
