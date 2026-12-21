import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { AgentAvailabilityProvider } from "./AgentAvailabilityProvider";
import { useBlueprintAgentId, useBlueprintAgentStatus } from "./agent-availability-context";

const post = vi.fn();

vi.mock("@/Blueprint/providers/ServiceProvider", () => ({
  useServiceContext: () => ({ client: { project: "proj", post } }),
}));

const mockConfig = vi.hoisted(() => ({ agentExternalId: "blueprint-agent" as string | undefined }));

vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({ application: { agentExternalId: mockConfig.agentExternalId } }),
}));

function AgentProbe() {
  return (
    <div>
      <span data-testid="agent-id">{useBlueprintAgentId() || "none"}</span>
      <span data-testid="agent-status">{useBlueprintAgentStatus()}</span>
    </div>
  );
}

function renderProvider() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retryDelay: 0 } } });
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

  it("reports available when agent is found and unavailable on error or missing config", async () => {
    post.mockResolvedValueOnce({ data: { items: [{ externalId: "blueprint-agent" }] } });
    const { unmount } = renderProvider();
    await waitFor(() => expect(screen.getByTestId("agent-id").textContent).toBe("blueprint-agent"));
    expect(screen.getByTestId("agent-status").textContent).toBe("available");
    unmount();

    post.mockRejectedValueOnce(Object.assign(new Error("not enabled"), { status: 403 }));
    const view2 = renderProvider();
    await waitFor(() => expect(screen.getByTestId("agent-status").textContent).toBe("unavailable"));
    view2.unmount();

    mockConfig.agentExternalId = undefined;
    renderProvider();
    expect(screen.getByTestId("agent-status").textContent).toBe("unavailable");
  });
});
