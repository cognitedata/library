import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { AgentAvailabilityProvider } from "./AgentAvailabilityProvider";
import { useBlueprintAgentId, useBlueprintAgentStatus } from "./agent-availability-context";

const post = vi.fn();

// Consumed via a direct hook import; mocking it avoids building the full provider tree for this test.
vi.mock("@/Blueprint/providers/ServiceProvider", () => ({
  useServiceContext: () => ({ client: { project: "proj", post } }),
}));

const mockConfig = vi.hoisted(() => ({
  agentExternalId: "blueprint-agent" as string | undefined,
}));

// Consumed via a direct hook import; mocking it avoids building the full provider tree for this test.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({
    application: { agentExternalId: mockConfig.agentExternalId },
  }),
}));

function AgentProbe() {
  const agentId = useBlueprintAgentId();
  const status = useBlueprintAgentStatus();
  return (
    <div>
      <span data-testid="agent-id">{agentId || "none"}</span>
      <span data-testid="agent-status">{status}</span>
    </div>
  );
}

function renderProvider() {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retryDelay: 0 } },
  });
  return render(
    <QueryClientProvider client={queryClient}>
      <AgentAvailabilityProvider>
        <AgentProbe />
      </AgentAvailabilityProvider>
    </QueryClientProvider>
  );
}

describe("AgentAvailabilityProvider", () => {
  beforeEach(() => {
    post.mockReset();
    mockConfig.agentExternalId = "blueprint-agent";
  });

  it("hides the agent and reports checking while the check is pending", () => {
    post.mockReturnValue(new Promise(() => {}));
    renderProvider();
    expect(screen.getByTestId("agent-id").textContent).toBe("none");
    expect(screen.getByTestId("agent-status").textContent).toBe("checking");
  });

  it("exposes the agent ID and reports available once the agent is found", async () => {
    post.mockResolvedValue({
      data: { items: [{ externalId: "blueprint-agent" }] },
    });
    renderProvider();
    await waitFor(() => expect(screen.getByTestId("agent-id").textContent).toBe("blueprint-agent"));
    expect(screen.getByTestId("agent-status").textContent).toBe("available");
  });

  it("keeps the agent hidden and reports unavailable when agents are not enabled", async () => {
    post.mockRejectedValue(Object.assign(new Error("not enabled"), { status: 403 }));
    renderProvider();
    await waitFor(() => expect(screen.getByTestId("agent-status").textContent).toBe("unavailable"));
    expect(screen.getByTestId("agent-id").textContent).toBe("none");
  });

  it("reports unavailable when the agent is not found", async () => {
    post.mockResolvedValue({ data: { items: [] } });
    renderProvider();
    await waitFor(() => expect(screen.getByTestId("agent-status").textContent).toBe("unavailable"));
    expect(screen.getByTestId("agent-id").textContent).toBe("none");
  });

  it("reports unavailable without querying when no agent is configured (disabled)", () => {
    mockConfig.agentExternalId = undefined;
    renderProvider();
    expect(screen.getByTestId("agent-id").textContent).toBe("none");
    expect(screen.getByTestId("agent-status").textContent).toBe("unavailable");
    expect(post).not.toHaveBeenCalled();
  });
});

describe("useBlueprintAgentId without a provider", () => {
  beforeEach(() => {
    mockConfig.agentExternalId = "blueprint-agent";
  });

  it("falls back to the app.json agent ID", () => {
    render(<AgentProbe />);
    expect(screen.getByTestId("agent-id").textContent).toBe("blueprint-agent");
  });
});

describe("useBlueprintAgentStatus without a provider", () => {
  beforeEach(() => {
    mockConfig.agentExternalId = "blueprint-agent";
  });

  it("returns available when app.json agent ID is present", () => {
    render(<AgentProbe />);
    expect(screen.getByTestId("agent-status").textContent).toBe("available");
  });

  it("returns unavailable when app.json agent ID is missing", () => {
    mockConfig.agentExternalId = undefined;
    render(<AgentProbe />);
    expect(screen.getByTestId("agent-status").textContent).toBe("unavailable");
  });
});
