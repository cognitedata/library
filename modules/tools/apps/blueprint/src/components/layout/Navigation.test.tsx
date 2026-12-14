import { AgentAvailabilityContext } from "@/Blueprint/agent/agent-availability-context";
import { Navigation } from "@/components/layout/Navigation";
import { NavigationProvider } from "@/contexts/NavigationContext";
import { createFakeHostAppApi } from "@/test-utils/hostAppApi";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { act } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

const connectToHostApp = vi.hoisted(() => vi.fn());

// connectToHostApp needs a Fusion parent window; stubbed to resolve with a fake host or reject.
vi.mock("@cognite/app-sdk", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@cognite/app-sdk")>()),
  connectToHostApp: () => connectToHostApp(),
}));

// The feedback modal needs feedback and toast providers unrelated to the navigation bar.
vi.mock("@/components/FeedbackModal/FeedbackModal", () => ({
  FeedbackModal: () => null,
}));

function renderNavigation(agentId: string) {
  return renderWithProviders(
    <NavigationProvider>
      <AgentAvailabilityContext.Provider
        value={{ agentId, status: agentId ? "available" : "unavailable" }}
      >
        <Navigation />
      </AgentAvailabilityContext.Provider>
    </NavigationProvider>,
    { user: { email: "jane.doe@example.com", role: "editor" } }
  );
}

describe("Navigation", () => {
  afterEach(() => {
    connectToHostApp.mockReset();
  });

  it("shows the Atlas button at the right end, just before the account menu", async () => {
    connectToHostApp.mockResolvedValue({ api: createFakeHostAppApi(), initialState: undefined });
    renderNavigation("blueprint-agent");

    const atlas = await screen.findByRole("button", { name: "Open the Atlas AI assistant" });
    const account = screen.getByRole("button", { name: "Open account menu" });

    expect(atlas.compareDocumentPosition(account) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    const navLinks = screen.getByRole("button", { name: "Rule Library" });
    expect(navLinks.compareDocumentPosition(atlas) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it("lists Settings before Feedback in the account menu", async () => {
    connectToHostApp.mockRejectedValue(new Error("No Fusion host"));
    renderNavigation("blueprint-agent");
    await userEvent.click(screen.getByRole("button", { name: "Open account menu" }));
    const items = await screen.findAllByRole("menuitem");
    expect(items.map((i) => i.textContent)).toEqual(["Settings", "Feedback"]);
  });

  it("leaves the Atlas button out when the app runs outside Fusion", async () => {
    connectToHostApp.mockRejectedValue(new Error("No Fusion host"));
    renderNavigation("blueprint-agent");
    await act(async () => {});

    expect(screen.getByRole("button", { name: "Open account menu" })).toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Open the Atlas AI assistant" })
    ).not.toBeInTheDocument();
  });
});
