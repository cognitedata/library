import { AgentAvailabilityContext } from "@/Blueprint/agent/agent-availability-context";
import { OpenAtlasButton } from "@/components/layout/OpenAtlasButton";
import { NavigationProvider } from "@/contexts/NavigationContext";
import { createFakeHostAppApi } from "@/test-utils/hostAppApi";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import type { HostAppAPI } from "@cognite/app-sdk";
import { act } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

const connectToHostApp = vi.hoisted(() => vi.fn());

vi.mock("@cognite/app-sdk", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@cognite/app-sdk")>()),
  connectToHostApp: () => connectToHostApp(),
}));

function renderButton(agentId: string) {
  return renderWithProviders(
    <NavigationProvider>
      <AgentAvailabilityContext.Provider
        value={{ agentId, status: agentId ? "available" : "unavailable" }}
      >
        <OpenAtlasButton />
      </AgentAvailabilityContext.Provider>
    </NavigationProvider>
  );
}

describe("OpenAtlasButton", () => {
  afterEach(() => {
    vi.restoreAllMocks();
    connectToHostApp.mockReset();
  });

  it("selects the blueprint agent and opens the Atlas sidebar", async () => {
    const api: HostAppAPI = createFakeHostAppApi();
    connectToHostApp.mockResolvedValue({ api, initialState: undefined });
    renderButton("blueprint-agent");

    await userEvent.click(
      await screen.findByRole("button", { name: "Open the Atlas AI assistant" })
    );
    await vi.waitFor(() => expect(api.sendAgentLayoutMode).toHaveBeenCalledTimes(1));
    expect(api.setActiveAgent).toHaveBeenCalledWith({ agentExternalId: "blueprint-agent" });
    expect(api.sendAgentLayoutMode).toHaveBeenCalledWith({
      mode: "sidebar",
      agentExternalId: "blueprint-agent",
    });
  });

  it("is hidden outside Fusion or when agent is unavailable", async () => {
    connectToHostApp.mockRejectedValue(new Error("No Fusion host"));
    renderButton("blueprint-agent");
    await act(async () => {});
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });
});
