import * as appSdk from "@cognite/app-sdk/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import App from "./App";

// Consumed via a direct hook import; mocking it avoids building the full provider tree for this test.
vi.mock("@cognite/app-sdk/react", () => ({
  CogniteSdkProvider: ({ children }: { children: React.ReactNode }) => children,
  useCogniteSdk: vi.fn(),
}));

// Static service import; stubbed to supply deterministic test application settings.
vi.mock("@/Blueprint/service/app-settings.service", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/service/app-settings.service")>();
  return {
    ...actual,
    AppSettingsService: {
      ...actual.AppSettingsService,
      load: vi.fn().mockResolvedValue({
        dataModelSettings: actual.APP_SETTINGS_DEFAULTS,
        application: { agentExternalId: "blueprint-agent" },
        accessControl: { superuserGroupIds: [], editorGroupIds: [] },
      }),
    },
  };
});

const agentAvailable = vi.hoisted(() => ({ value: true }));

// Static helper import; hoisted mock controls agent availability state for navigation.
vi.mock("@/Blueprint/agent/checkBlueprintAgentAvailable", () => ({
  checkBlueprintAgentAvailable: vi.fn(() => Promise.resolve(agentAvailable.value)),
}));

// Collaborator has no injection seam; stub avoids live DMS calls during app bootstrap.
vi.mock("@/Blueprint/service/blueprint-dms.service", () => ({
  default: class MockBlueprintDMSService {
    static loadAppConfig = vi.fn().mockResolvedValue(null);
    static ensureBlueprintUser = vi.fn().mockResolvedValue("");
    constructor(_c: unknown, _u: unknown) {
      void _c;
      void _u;
    }
  },
}));

// Instantiated directly in App; stub bypasses live CDF data model validation.
vi.mock("@/Blueprint/service/blueprint-datamodel.service", () => ({
  default: class BlueprintDataModelService {
    validateDataModel = vi.fn().mockResolvedValue({ valid: true, errors: [] as string[] });
    constructor(_client: unknown) {
      void _client;
    }
  },
}));

// Route page component; stubbed to isolate AppShell layout and routing behavior.
vi.mock("@/pages/Home", () => ({
  Home: () => <div data-testid="home-page">HomeStub</div>,
}));

// Route page component; stubbed to isolate AppShell layout and routing behavior.
vi.mock("@/pages/Settings", () => ({
  Settings: () => <div data-testid="settings-page">SettingsStub</div>,
}));

// Route page component; stubbed to isolate AppShell layout and routing behavior.
vi.mock("@/pages/ReportsPage", () => ({
  ReportsPage: () => <div data-testid="reports-page">ReportsStub</div>,
}));

// Route page component; stubbed to isolate AppShell layout and routing behavior.
vi.mock("@/pages/BlueprintRoute", () => ({
  BlueprintRoute: () => <div data-testid="blueprint-page-stub">BlueprintRouteStub</div>,
}));

// Route page component; stubbed to isolate AppShell layout and routing behavior.
vi.mock("@/pages/RuleLibrary", () => ({
  RuleLibraryPage: () => <div data-testid="rule-library-stub">RuleLibraryStub</div>,
}));

// Consumed via direct hook import; stubbed to avoid live queries during shell render.
vi.mock("@/Blueprint/hooks/useQuery/useListBlueprintsQuery", () => ({
  default: () => ({ data: [], isLoading: false, error: null }),
}));

// Consumed via direct hook import; stubbed to avoid live queries during shell render.
vi.mock("@/hooks/useQuery/useActivityFeedQuery", () => ({
  useActivityFeedQuery: () => ({ data: [] }),
}));

// Consumed via direct hook import; stubbed to supply a fixed editor role for shell navigation.
vi.mock("@/Blueprint/hooks/useAppRole", () => ({
  useAppRole: () => ({ role: "editor" }),
}));

function jwtFromPayload(payload: Record<string, unknown>): string {
  const body = btoa(JSON.stringify(payload)).replace(/=+$/, "");
  return `h.${body}.s`;
}

function renderApp() {
  const qc = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  return render(
    <QueryClientProvider client={qc}>
      <App />
    </QueryClientProvider>
  );
}

describe("App shell", () => {
  beforeEach(async () => {
    vi.clearAllMocks();
    // Navigation is mirrored into the URL, so each test must start from the Home route.
    window.history.replaceState(null, "", "/");
    const { createMockCogniteClient } = await import("@/test-utils/mockClient");
    const mockClient = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(mockClient, "authenticate").mockResolvedValue(
      jwtFromPayload({
        email: "nav@test.com",
        ext: {
          email: "nav@test.com",
          fuid: "fuid-1",
          ext_group_ids: [] as string[],
        },
      })
    );
    vi.spyOn(mockClient.groups, "list").mockResolvedValue([]);
    vi.spyOn(mockClient.instances, "retrieve").mockResolvedValue({ items: [] });

    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(mockClient);
  });

  it("renders navigation with Home active on initial route", async () => {
    renderApp();
    expect(await screen.findByRole("button", { name: "Blueprints" })).toBeInTheDocument();
    expect(await screen.findByTestId("home-page")).toBeInTheDocument();
  });

  it("navigates to Reports when Reports nav is clicked", async () => {
    const user = userEvent.setup();
    renderApp();
    await screen.findByTestId("home-page");
    await user.click(await screen.findByRole("button", { name: "Reports" }));
    await waitFor(() => {
      expect(screen.getByTestId("reports-page")).toBeInTheDocument();
    });
  });

  it("renders Reports when deep linked to reports and agent is available", async () => {
    window.history.replaceState(null, "", "/?page=reports");
    renderApp();
    expect(await screen.findByTestId("reports-page")).toBeInTheDocument();
  });

  it("navigates home when deep linked to reports and agent is unavailable", async () => {
    agentAvailable.value = false;
    try {
      window.history.replaceState(null, "", "/?page=reports");
      renderApp();
      expect(await screen.findByTestId("home-page")).toBeInTheDocument();
      expect(screen.queryByTestId("reports-page")).not.toBeInTheDocument();
      expect(window.location.search).toBe("");
    } finally {
      agentAvailable.value = true;
    }
  });

  it("hides Reports nav when the Blueprint agent is unavailable", async () => {
    agentAvailable.value = false;
    try {
      renderApp();
      expect(await screen.findByRole("button", { name: "Rule Library" })).toBeInTheDocument();
      expect(screen.queryByRole("button", { name: "Reports" })).not.toBeInTheDocument();
    } finally {
      agentAvailable.value = true;
    }
  });

  it("navigates to Settings when Settings nav is clicked", async () => {
    const user = userEvent.setup();
    renderApp();
    await screen.findByTestId("home-page");
    await user.click(screen.getByRole("button", { name: "Open account menu" }));
    await user.click(await screen.findByRole("menuitem", { name: "Settings" }));
    await waitFor(() => {
      expect(screen.getByTestId("settings-page")).toBeInTheDocument();
    });
  });

  it("navigates to Rule Library when Rule Library nav is clicked", async () => {
    const user = userEvent.setup();
    renderApp();
    await screen.findByTestId("home-page");
    await user.click(screen.getByRole("button", { name: "Rule Library" }));
    await waitFor(() => {
      expect(screen.getByTestId("rule-library-stub")).toBeInTheDocument();
    });
  });
});
