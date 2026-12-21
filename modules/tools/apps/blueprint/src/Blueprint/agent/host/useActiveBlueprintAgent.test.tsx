import { AgentAvailabilityContext } from "@/Blueprint/agent/agent-availability-context";
import { createFakeHostAppApi } from "@/test-utils/hostAppApi";
import type { HostAppAPI } from "@cognite/app-sdk";
import { renderHook } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { useActiveBlueprintAgent } from "./useActiveBlueprintAgent";

const host = vi.hoisted(() => ({ api: null as HostAppAPI | null }));

vi.mock("@/contexts/NavigationContext", () => ({ useHostAppApi: () => host.api }));
vi.mock("@/contexts/AppConfigContext", () => ({ useAppConfig: () => ({ application: {} }) }));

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

  it("selects the blueprint agent once per host connection and waits for host and agent", () => {
    const api = createFakeHostAppApi();
    const view = renderWith(null, "");
    expect(api.setActiveAgent).not.toHaveBeenCalled();

    view.rerender({ hostApi: api, agentId: "blueprint-agent" });
    view.rerender();
    expect(api.setActiveAgent).toHaveBeenCalledTimes(1);
    expect(api.setActiveAgent).toHaveBeenCalledWith({ agentExternalId: "blueprint-agent" });
  });
});
