import { AgentAvailabilityContext } from "@/Blueprint/agent/agent-availability-context";
import { OpenAtlasButton } from "@/components/layout/OpenAtlasButton";
import { NavigationProvider, useHostAppApi } from "@/contexts/NavigationContext";
import { createFakeHostAppApi } from "@/test-utils/hostAppApi";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import type { HostAppAPI } from "@cognite/app-sdk";
import { act } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

const connectToHostApp = vi.hoisted(() => vi.fn());

// connectToHostApp needs a Fusion parent window; stubbed to resolve with a fake host or reject.
vi.mock("@cognite/app-sdk", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@cognite/app-sdk")>()),
  connectToHostApp: () => connectToHostApp(),
}));

function HostStatus() {
  return <span>{useHostAppApi() ? "host connected" : "no host"}</span>;
}

function renderButton(agentId: string) {
  return renderWithProviders(
    <NavigationProvider>
      <AgentAvailabilityContext.Provider
        value={{ agentId, status: agentId ? "available" : "unavailable" }}
      >
        <HostStatus />
        <OpenAtlasButton />
      </AgentAvailabilityContext.Provider>
    </NavigationProvider>
  );
}

function connectedHost(overrides: Partial<HostAppAPI> = {}): HostAppAPI {
  const api = createFakeHostAppApi(overrides);
  connectToHostApp.mockResolvedValue({ api, initialState: undefined });
  return api;
}

describe("OpenAtlasButton", () => {
  afterEach(() => {
    vi.restoreAllMocks();
    connectToHostApp.mockReset();
  });

  it("opens the Atlas sidebar on the blueprint agent", async () => {
    const api = connectedHost();
    renderButton("blueprint-agent");

    const button = await screen.findByRole("button", { name: "Open the Atlas AI assistant" });
    expect(button).toHaveTextContent("Atlas");
    await userEvent.click(button);

    await vi.waitFor(() => expect(api.sendAgentLayoutMode).toHaveBeenCalledTimes(1));
    expect(vi.mocked(api.sendAgentLayoutMode).mock.calls[0][0]).toStrictEqual({
      mode: "sidebar",
      agentExternalId: "blueprint-agent",
    });
    expect(api.setActiveAgent).toHaveBeenCalledWith({ agentExternalId: "blueprint-agent" });
    // The agent is selected before the sidebar opens, so Atlas opens on it.
    const selected = vi.mocked(api.setActiveAgent).mock.invocationCallOrder.at(-1) ?? 0;
    expect(selected).toBeLessThan(vi.mocked(api.sendAgentLayoutMode).mock.invocationCallOrder[0]);
  });

  it("still opens the sidebar when the host cannot select the agent", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const api = connectedHost({
      setActiveAgent: vi.fn(async () => Promise.reject(new Error("unsupported"))),
    });
    renderButton("blueprint-agent");

    await userEvent.click(
      await screen.findByRole("button", { name: "Open the Atlas AI assistant" })
    );

    await vi.waitFor(() => expect(api.sendAgentLayoutMode).toHaveBeenCalledTimes(1));
    expect(warn).toHaveBeenCalledWith(
      expect.any(String),
      "Could not select the blueprint agent in Atlas",
      expect.objectContaining({ message: "unsupported" })
    );
  });

  it("is hidden outside Fusion", async () => {
    connectToHostApp.mockRejectedValue(new Error("No Fusion host"));
    renderButton("blueprint-agent");
    await act(async () => {});

    expect(screen.getByText("no host")).toBeInTheDocument();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });

  it("is hidden while the blueprint agent is unavailable", async () => {
    connectedHost();
    renderButton("");

    expect(await screen.findByText("host connected")).toBeInTheDocument();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });

  it("logs instead of failing when the host cannot open the sidebar", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    connectedHost({ sendAgentLayoutMode: vi.fn(async () => Promise.reject(new Error("busy"))) });
    renderButton("blueprint-agent");

    await userEvent.click(
      await screen.findByRole("button", { name: "Open the Atlas AI assistant" })
    );

    await vi.waitFor(() =>
      expect(warn).toHaveBeenCalledWith(
        expect.any(String),
        "Could not open the Atlas sidebar",
        expect.objectContaining({ message: "busy" })
      )
    );
  });
});
