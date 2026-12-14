import * as appSdk from "@cognite/app-sdk/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import { useEffect } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

const navState = {
  currentPage: "blueprint" as const,
  activeBlueprintId: "bp-test-1" as string | null,
};

let blueprintRouteMountCount = 0;

// Stubs navigation context to simulate route states without relying on browser routing.
vi.mock("@/contexts/NavigationContext", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/contexts/NavigationContext")>();
  return {
    ...actual,
    useNavigation: () => ({
      currentPage: navState.currentPage,
      activeBlueprintId: navState.activeBlueprintId,
      navigate: vi.fn(),
      setNavigationGuard: vi.fn(),
    }),
  };
});

// Cognite SDK provider requires auth/network; stub passes children and mocks SDK client.
vi.mock("@cognite/app-sdk/react", () => ({
  CogniteSdkProvider: ({ children }: { children: React.ReactNode }) => children,
  useCogniteSdk: vi.fn(),
}));

// Static service import used during boot; stubbed to avoid live CDF settings fetching.
vi.mock("@/Blueprint/service/app-settings.service", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/service/app-settings.service")>();
  return {
    ...actual,
    AppSettingsService: {
      ...actual.AppSettingsService,
      load: vi.fn().mockResolvedValue({
        dataModelSettings: actual.APP_SETTINGS_DEFAULTS,
        application: {},
        accessControl: { superuserGroupIds: [], editorGroupIds: [] },
      }),
    },
  };
});

// Static service class initialized on boot; stubbed to avoid DMS network calls.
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

// Static service class instantiated on boot; stubbed to skip data model validation.
vi.mock("@/Blueprint/service/blueprint-datamodel.service", () => ({
  default: class BlueprintDataModelService {
    validateDataModel = vi.fn().mockResolvedValue({ valid: true, errors: [] as string[] });
    constructor(_client: unknown) {
      void _client;
    }
  },
}));

// Page component stubbed to isolate top-level routing without loading the Home subtree.
vi.mock("@/pages/Home", () => ({
  Home: () => <div data-testid="home-page">HomeStub</div>,
}));

// Page component stubbed to isolate top-level routing without loading Settings subtree.
vi.mock("@/pages/Settings", () => ({
  Settings: () => <div data-testid="settings-page">SettingsStub</div>,
}));

// Page component stubbed to isolate top-level routing without loading ReportsPage subtree.
vi.mock("@/pages/ReportsPage", () => ({
  ReportsPage: () => <div data-testid="reports-page">ReportsStub</div>,
}));

// Page component stubbed to isolate top-level routing without loading BlueprintRoute subtree.
vi.mock("@/pages/BlueprintRoute", () => ({
  BlueprintRoute: () => {
    useEffect(() => {
      blueprintRouteMountCount++;
    }, []);
    return <div data-testid="blueprint-page-stub">BlueprintRouteStub</div>;
  },
}));

// Page component stubbed to isolate top-level routing without loading RuleLibrary subtree.
vi.mock("@/pages/RuleLibrary", () => ({
  RuleLibraryPage: () => <div data-testid="rule-library-stub">RuleLibraryStub</div>,
}));

// Consumed via direct hook import; stubbed to return empty blueprint list without network queries.
vi.mock("@/Blueprint/hooks/useQuery/useListBlueprintsQuery", () => ({
  default: () => ({ data: [], isLoading: false, error: null }),
}));

// Consumed via direct hook import; stubbed to avoid network activity feed queries.
vi.mock("@/hooks/useQuery/useActivityFeedQuery", () => ({
  useActivityFeedQuery: () => ({ data: [] }),
}));

// Consumed via direct hook import; stubbed to provide a deterministic user role.
vi.mock("@/Blueprint/hooks/useAppRole", () => ({
  useAppRole: () => ({ role: "editor" }),
}));

import App from "./App";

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

describe("App blueprint route", () => {
  beforeEach(async () => {
    vi.clearAllMocks();
    const { createMockCogniteClient } = await import("@/test-utils/mockClient");
    const mockClient = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(mockClient, "authenticate").mockResolvedValue(
      jwtFromPayload({
        email: "nav@test.com",
        ext: { email: "nav@test.com", fuid: "fuid-1", ext_group_ids: [] as string[] },
      })
    );
    vi.spyOn(mockClient.groups, "list").mockResolvedValue([]);
    vi.spyOn(mockClient.instances, "retrieve").mockResolvedValue({ items: [] });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(mockClient);
  });

  it("uses overflow-hidden on main when blueprint route is active", async () => {
    const { container } = renderApp();
    await waitFor(() => {
      expect(screen.getByTestId("blueprint-page-stub")).toBeInTheDocument();
    });
    const main = container.querySelector("main");
    expect(main?.className).toContain("overflow-hidden");
    expect(main?.className).not.toContain("overflow-y-auto");
  });

  it("different activeBlueprintId remounts BlueprintRoute, same id does not", async () => {
    blueprintRouteMountCount = 0;
    navState.activeBlueprintId = "bp-1";
    const { rerender } = renderApp();

    await waitFor(() => {
      expect(screen.getByTestId("blueprint-page-stub")).toBeInTheDocument();
    });
    expect(blueprintRouteMountCount).toBe(1);

    // Re-rendering with the same activeBlueprintId preserves the component instance
    rerender(
      <QueryClientProvider client={new QueryClient()}>
        <App />
      </QueryClientProvider>
    );
    expect(blueprintRouteMountCount).toBe(1);

    // Re-rendering with a different activeBlueprintId remounts BlueprintRoute
    navState.activeBlueprintId = "bp-2";
    rerender(
      <QueryClientProvider client={new QueryClient()}>
        <App />
      </QueryClientProvider>
    );
    expect(blueprintRouteMountCount).toBe(2);
  });
});
