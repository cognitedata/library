import { AgentAvailabilityContext } from "@/Blueprint/agent/agent-availability-context";
import { createFakeHostAppApi } from "@/test-utils/hostAppApi";
import type { HostAppAPI } from "@cognite/app-sdk";
import { renderHook } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { useActiveBlueprintAgent } from "./useActiveBlueprintAgent";

const host = vi.hoisted(() => ({ api: null as HostAppAPI | null }));

vi.mock("@/contexts/NavigationContext", () => ({
  useHostAppApi: () => host.api,
}));

// The agent id comes from AgentAvailabilityContext below; app config is only its fallback.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({ application: {} }),
}));

function renderWith(hostApi: HostAppAPI | null, agentId: string) {
  host.api = hostApi;
  let currentAgentId = agentId;
  const wrapper = ({ children }: { children: ReactNode }) => (
    <AgentAvailabilityContext.Provider
      value={{ agentId: currentAgentId, status: currentAgentId ? "available" : "unavailable" }}
    >
      {children}
    </AgentAvailabilityContext.Provider>
  );
  const view = renderHook(() => useActiveBlueprintAgent(), { wrapper });
  return {
    rerender(next: { hostApi?: HostAppAPI | null; agentId?: string } = {}) {
      if (next.hostApi !== undefined) host.api = next.hostApi;
      if (next.agentId !== undefined) currentAgentId = next.agentId;
      view.rerender();
    },
  };
}

describe("useActiveBlueprintAgent", () => {
  afterEach(() => {
    vi.restoreAllMocks();
    host.api = null;
  });

  it("selects the blueprint agent once per host connection", () => {
    const api = createFakeHostAppApi();
    const view = renderWith(api, "blueprint-agent");
    view.rerender();

    expect(api.setActiveAgent).toHaveBeenCalledTimes(1);
    expect(api.setActiveAgent).toHaveBeenCalledWith({ agentExternalId: "blueprint-agent" });

    const reconnected = createFakeHostAppApi();
    view.rerender({ hostApi: reconnected });
    expect(reconnected.setActiveAgent).toHaveBeenCalledTimes(1);
    expect(api.setActiveAgent).toHaveBeenCalledTimes(1);
  });

  it("waits for the Fusion host", () => {
    const api = createFakeHostAppApi();
    const view = renderWith(null, "blueprint-agent");
    view.rerender();
    expect(api.setActiveAgent).not.toHaveBeenCalled();

    view.rerender({ hostApi: api });
    expect(api.setActiveAgent).toHaveBeenCalledTimes(1);
  });

  it("waits until the agent is available", () => {
    const api = createFakeHostAppApi();
    const view = renderWith(api, "");
    expect(api.setActiveAgent).not.toHaveBeenCalled();

    view.rerender({ agentId: "blueprint-agent" });
    expect(api.setActiveAgent).toHaveBeenCalledTimes(1);
  });

  it("logs instead of failing when the host cannot select the agent", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const api = createFakeHostAppApi({
      setActiveAgent: vi.fn(async () => Promise.reject(new Error("unsupported"))),
    });
    renderWith(api, "blueprint-agent");

    await vi.waitFor(() =>
      expect(warn).toHaveBeenCalledWith(
        expect.any(String),
        "Could not select the blueprint agent in Atlas",
        expect.objectContaining({ message: "unsupported" })
      )
    );
  });
});
