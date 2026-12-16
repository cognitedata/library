import type { CogniteClient } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";
import { checkBlueprintAgentAvailable } from "./checkBlueprintAgentAvailable";

function clientWithPost(post: ReturnType<typeof vi.fn>): CogniteClient {
  return { project: "proj", post } as unknown as CogniteClient;
}

function httpError(status: number): Error & { status: number } {
  return Object.assign(new Error(`HTTP ${status}`), { status });
}

describe("checkBlueprintAgentAvailable", () => {
  it("returns false without calling the API when no agent is configured", async () => {
    const post = vi.fn();
    await expect(checkBlueprintAgentAvailable(clientWithPost(post), "")).resolves.toBe(false);
    expect(post).not.toHaveBeenCalled();
  });

  it("looks the agent up by ID, ignoring unknown IDs", async () => {
    const post = vi
      .fn()
      .mockResolvedValue({ data: { items: [{ externalId: "blueprint-agent" }] } });
    await expect(
      checkBlueprintAgentAvailable(clientWithPost(post), "blueprint-agent")
    ).resolves.toBe(true);
    expect(post).toHaveBeenCalledWith("api/v1/projects/proj/ai/agents/byids", {
      headers: { "cdf-version": "alpha" },
      data: { items: [{ externalId: "blueprint-agent" }], ignoreUnknownIds: true },
    });
  });

  it("returns false when the agent is not deployed", async () => {
    const post = vi.fn().mockResolvedValue({ data: { items: [] } });
    await expect(
      checkBlueprintAgentAvailable(clientWithPost(post), "blueprint-agent")
    ).resolves.toBe(false);
  });

  it.each([403, 404])("returns false when the agents API responds %i", async (status) => {
    const post = vi.fn().mockRejectedValue(httpError(status));
    await expect(
      checkBlueprintAgentAvailable(clientWithPost(post), "blueprint-agent")
    ).resolves.toBe(false);
  });

  it("rethrows transient failures so they can be retried", async () => {
    const post = vi.fn().mockRejectedValue(httpError(503));
    await expect(
      checkBlueprintAgentAvailable(clientWithPost(post), "blueprint-agent")
    ).rejects.toThrow("HTTP 503");
  });
});
