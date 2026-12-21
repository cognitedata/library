import { AgentAvailabilityContext } from "@/Blueprint/agent/agent-availability-context";
import { resetBlueprintAgentServerQueue } from "@/Blueprint/agent/host/blueprintAgentServerQueue";
import {
  type UseBlueprintAgentServerOptions,
  useBlueprintAgentServer,
} from "@/Blueprint/agent/host/useBlueprintAgentServer";
import { createFakeHostAppApi } from "@/test-utils/hostAppApi";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders } from "@/test-utils/renderWithProviders";
import type { HostAppAPI } from "@cognite/app-sdk";
import { waitFor } from "@testing-library/react";
import { type ReactNode, useRef } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";

const host = vi.hoisted(() => ({ api: null as HostAppAPI | null }));

vi.mock("@/contexts/NavigationContext", () => ({
  useHostAppApi: () => host.api,
}));

vi.mock("@/Blueprint/agent/blueprintToolHandlers", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/agent/blueprintToolHandlers")>();
  return { ...actual, dispatchBlueprintClientTool: vi.fn() };
});

function Harness({
  blueprintExternalId,
  options,
}: {
  blueprintExternalId: string;
  options?: Partial<UseBlueprintAgentServerOptions>;
}) {
  const ornateViewer = useRef(undefined);
  useBlueprintAgentServer({
    blueprintExternalId,
    ready: true,
    summaryKey: "",
    ornateViewer,
    getOpenCommentRootsByShapeId: () => new Map(),
    getCommentResourceLabel: () => "",
    requestSaveReport: () => {},
    ...options,
  });
  return null;
}

function Agent({ id = "blueprint-agent", children }: { id?: string; children: ReactNode }) {
  return (
    <AgentAvailabilityContext.Provider
      value={{ agentId: id, status: id ? "available" : "unavailable" }}
    >
      {children}
    </AgentAvailabilityContext.Provider>
  );
}

describe("useBlueprintAgentServer", () => {
  const client = createMockCogniteClient();

  afterEach(() => {
    host.api = null;
    resetBlueprintAgentServerQueue();
    vi.clearAllMocks();
  });

  it("registers the agent server when ready and unregisters on unmount", async () => {
    const api = createFakeHostAppApi();
    host.api = api;
    const { unmount } = renderWithProviders(
      <Agent>
        <Harness blueprintExternalId="bp-1" />
      </Agent>,
      { mockClient: client }
    );

    await waitFor(() => expect(api.registerAgentServer).toHaveBeenCalledTimes(1));
    unmount();
    await waitFor(() => expect(api.unregisterAgentServer).toHaveBeenCalledTimes(1));
  });

  it("does not register when agent is unavailable", async () => {
    const api = createFakeHostAppApi();
    host.api = api;
    renderWithProviders(
      <Agent id="">
        <Harness blueprintExternalId="bp-1" />
      </Agent>,
      { mockClient: client }
    );
    expect(api.registerAgentServer).not.toHaveBeenCalled();
  });
});
