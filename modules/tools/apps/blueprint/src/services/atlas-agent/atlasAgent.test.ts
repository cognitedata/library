import { createMockCogniteClient } from "@/test-utils/mockClient";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AtlasAgentService } from "./atlasAgent";
import { CDFHelper } from "./cdfHelper";

function reply(text: string, cursor?: string) {
  return {
    agentId: "agent",
    response: { cursor, messages: [{ content: { text }, role: "agent" }], type: "result" },
    text,
  };
}

describe("AtlasAgentService.sendMessageStreaming", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("forwards cursor and callbacks and returns the agent reply", async () => {
    const chatWithAgent = vi
      .spyOn(CDFHelper.prototype, "chatWithAgent")
      .mockImplementation(async (_agentId, _message, onProgress, _cursor, onChunk) => {
        onProgress?.("Working");
        onChunk?.("Partial ");
        return reply("Partial response", "cursor-2");
      });
    const onProgress = vi.fn();
    const onChunk = vi.fn();
    const service = new AtlasAgentService(createMockCogniteClient(), "agent-2");

    const result = await service.sendMessageStreaming("stream me", "cursor-1", onProgress, onChunk);

    expect(chatWithAgent).toHaveBeenCalledWith(
      "agent-2",
      "stream me",
      onProgress,
      "cursor-1",
      onChunk
    );
    expect(onProgress.mock.calls).toEqual([["Agent thinking"], ["Working"]]);
    expect(onChunk).toHaveBeenCalledWith("Partial ");
    expect(result).toEqual({
      agentId: "agent-2",
      response: {
        type: "result",
        cursor: "cursor-2",
        messages: [{ role: "agent", content: { type: "text", text: "Partial response" } }],
      },
    });
  });

  it("returns no messages when the agent sends no reply", async () => {
    vi.spyOn(CDFHelper.prototype, "chatWithAgent").mockResolvedValue({
      agentId: "agent",
      response: { messages: [], type: "result" },
      text: "",
    });
    const service = new AtlasAgentService(createMockCogniteClient(), "agent-3");

    const result = await service.sendMessageStreaming("hello");

    expect(result.response.messages).toEqual([]);
  });

  it("wraps errors from the helper", async () => {
    vi.spyOn(CDFHelper.prototype, "chatWithAgent").mockRejectedValue(new Error("network down"));
    const service = new AtlasAgentService(createMockCogniteClient(), "agent-4");

    await expect(service.sendMessageStreaming("fail")).rejects.toThrow(
      "Failed to chat with agent: network down"
    );
  });

  it("wraps non-Error failures", async () => {
    vi.spyOn(CDFHelper.prototype, "chatWithAgent").mockRejectedValue("timeout");
    const service = new AtlasAgentService(createMockCogniteClient(), "agent-5");

    await expect(service.sendMessageStreaming("fail")).rejects.toThrow(
      "Failed to chat with agent: Unknown error"
    );
  });
});
