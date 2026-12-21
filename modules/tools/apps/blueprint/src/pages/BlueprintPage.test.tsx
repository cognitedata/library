import App from "@/App";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { BlueprintRoute } from "@/pages/BlueprintRoute";
import { makeBlueprintDefinition, makeBlueprintReference } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import * as appSdk from "@cognite/app-sdk/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, waitFor } from "@testing-library/react";
import { type ReactNode, useEffect, useRef } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

const navState = {
  currentPage: "blueprint" as const,
  activeBlueprintId: "bp-1" as string | null,
};

let innerMountCount = 0;
let lastRefInstance: { dirty: boolean } | null = null;

vi.mock("@cognite/app-sdk/react", () => ({
  CogniteSdkProvider: ({ children }: { children: ReactNode }) => children,
  useCogniteSdk: vi.fn(),
}));

vi.mock("@/app-config", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/app-config")>();
  return { ...actual, AppConfigGate: ({ children }: { children: ReactNode }) => children };
});

vi.mock("@/Blueprint/pages/BlueprintPage", () => ({
  default: () => {
    const stateRef = useRef({ dirty: false });
    useEffect(() => {
      innerMountCount += 1;
      lastRefInstance = stateRef.current;
    }, []);
    return <div data-testid="blueprint-inner">BlueprintInnerStub</div>;
  },
}));

vi.mock("@/Blueprint/providers/BlueprintContextProvider", () => ({
  BlueprintProvider: ({ children }: { children: ReactNode }) => <>{children}</>,
}));

vi.mock("@/Blueprint/components/RecentlyDeletedBlueprint/RecentlyDeletedBlueprintGate", () => ({
  RecentlyDeletedBlueprintGate: ({ children }: { children: ReactNode }) => <>{children}</>,
}));

vi.mock("@/Blueprint/providers/ServiceProvider", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/providers/ServiceProvider")>();
  return { ...actual, ServiceProvider: ({ children }: { children: ReactNode }) => <>{children}</> };
});

vi.mock("@/contexts/FeedbackContext", () => ({
  FeedbackProvider: ({ children }: { children: ReactNode }) => <>{children}</>,
}));

vi.mock("@/Blueprint/agent/AgentAvailabilityProvider", () => ({
  AgentAvailabilityProvider: ({ children }: { children: ReactNode }) => <>{children}</>,
}));

vi.mock("@/contexts/ProfilesContext", () => ({
  ProfilesProvider: ({ children }: { children: ReactNode }) => <>{children}</>,
}));

vi.mock("@/contexts/AppConfigContext", () => ({
  AppConfigProvider: ({ children }: { children: ReactNode }) => <>{children}</>,
  useAppConfig: () => ({}),
}));

vi.mock("@/pages/RuleLibrary", () => ({ RuleLibraryPage: () => null }));
vi.mock("@/pages/Home", () => ({ Home: () => null }));
vi.mock("@/pages/Settings", () => ({ Settings: () => null }));
vi.mock("@/pages/ReportsPage", () => ({ ReportsPage: () => null }));
vi.mock("@/components/layout/Navigation", () => ({ Navigation: () => null }));
vi.mock("@/hooks/useBlueprintAgentStatus", () => ({
  useBlueprintAgentStatus: () => "available",
  useActiveBlueprintAgent: () => {},
}));

vi.mock("@/contexts/NavigationContext", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/contexts/NavigationContext")>();
  return {
    ...actual,
    NavigationProvider: ({ children }: { children: ReactNode }) => <>{children}</>,
    useHostAppApi: () => null,
    useNavigation: () => ({
      navigate: vi.fn(),
      setNavigationGuard: vi.fn(),
      currentPage: navState.currentPage,
      activeBlueprintId: navState.activeBlueprintId,
    }),
  };
});

describe("BlueprintRoute (shell)", () => {
  beforeEach(() => {
    innerMountCount = 0;
    lastRefInstance = null;
    navState.activeBlueprintId = "bp-1";
  });

  it("renders stubbed inner blueprint content", async () => {
    renderWithProviders(<BlueprintRoute />, {
      blueprintService: {
        load: vi.fn().mockResolvedValue({
          definition: makeBlueprintDefinition(),
          reference: makeBlueprintReference(),
        }),
      } as unknown as IBlueprintService,
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });
    expect(await screen.findByTestId("blueprint-inner")).toBeInTheDocument();
  });

  it("remounts a fresh BlueprintPage when activeBlueprintId changes (no refs or dirty state carry over)", async () => {
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(
      createMockCogniteClient({ project: "test-project" })
    );
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const { rerender } = render(
      <QueryClientProvider client={qc}>
        <App />
      </QueryClientProvider>
    );

    await waitFor(() => {
      expect(screen.getByTestId("blueprint-inner")).toBeInTheDocument();
    });
    expect(innerMountCount).toBe(1);
    if (lastRefInstance) lastRefInstance.dirty = true;
    const firstRef = lastRefInstance;

    rerender(
      <QueryClientProvider client={qc}>
        <App />
      </QueryClientProvider>
    );
    expect(innerMountCount).toBe(1);
    expect(lastRefInstance).toBe(firstRef);
    expect(lastRefInstance?.dirty).toBe(true);

    navState.activeBlueprintId = "bp-2";
    rerender(
      <QueryClientProvider client={qc}>
        <App />
      </QueryClientProvider>
    );
    expect(innerMountCount).toBe(2);
    expect(lastRefInstance).not.toBe(firstRef);
    expect(lastRefInstance?.dirty).toBe(false);
  });
});
