import { NavigationProvider, useHostAppApi, useNavigation } from "@/contexts/NavigationContext";
import { BLUEPRINT_ID_QUERY_PARAM } from "@/contexts/navigationUrl";
import { act, renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const connectToHostAppMock = vi.fn();

function createHostApiMock(overrides: Record<string, unknown> = {}) {
  return {
    syncInternalState: vi.fn().mockResolvedValue(true),
    getProject: vi.fn().mockResolvedValue("acme-dev"),
    getBaseUrl: vi.fn().mockResolvedValue("https://az-eastus-1.cognitedata.com"),
    ...overrides,
  };
}

// External SDK host integration; stubbed to control host app communication in unit tests.
vi.mock("@cognite/app-sdk", () => ({
  connectToHostApp: (...args: unknown[]) => connectToHostAppMock(...args),
}));

function wrapper({ children }: { children: ReactNode }) {
  return <NavigationProvider>{children}</NavigationProvider>;
}

describe("NavigationContext", () => {
  const originalLocation = window.location;
  const originalReferrer = Object.getOwnPropertyDescriptor(document, "referrer");

  beforeEach(() => {
    window.history.replaceState(null, "", "/project/custom-apps/app/blueprint?cluster=test");
    Object.defineProperty(document, "referrer", {
      configurable: true,
      value:
        "https://acme.fusion.cognite.com/acme-dev/custom-apps/development/blueprint/3001?cluster=az-eastus-1.cognitedata.com&workspace=flows",
    });
    connectToHostAppMock.mockResolvedValue({
      api: createHostApiMock(),
      initialState: undefined,
    });
  });

  afterEach(() => {
    Object.defineProperty(window, "location", {
      configurable: true,
      value: originalLocation,
    });
    if (originalReferrer) {
      Object.defineProperty(document, "referrer", originalReferrer);
    }
  });

  it("starts on home and navigates without a guard", () => {
    const { result } = renderHook(() => useNavigation(), { wrapper });

    expect(result.current.currentPage).toBe("home");
    expect(result.current.activeBlueprintId).toBeNull();

    act(() => {
      result.current.navigate("settings");
    });

    expect(result.current.currentPage).toBe("settings");
    expect(window.location.search).toContain("page=settings");
  });

  it("initializes from blueprintId query param", () => {
    window.history.replaceState(
      null,
      "",
      `/project/custom-apps/app/blueprint?cluster=test&${BLUEPRINT_ID_QUERY_PARAM}=bp-from-url`
    );

    const { result } = renderHook(() => useNavigation(), { wrapper });

    expect(result.current.currentPage).toBe("blueprint");
    expect(result.current.activeBlueprintId).toBe("bp-from-url");
  });

  it("navigates to blueprint with blueprintId in URL", () => {
    const { result } = renderHook(() => useNavigation(), { wrapper });

    act(() => {
      result.current.navigate("blueprint", { blueprintId: "bp-shared" });
    });

    expect(result.current.currentPage).toBe("blueprint");
    expect(result.current.activeBlueprintId).toBe("bp-shared");
    expect(window.location.search).toContain(`${BLUEPRINT_ID_QUERY_PARAM}=bp-shared`);
    expect(window.location.search).toContain("cluster=test");
  });

  it("blocks navigation when guard resolves false", async () => {
    const { result } = renderHook(() => useNavigation(), { wrapper });

    act(() => {
      result.current.setNavigationGuard(() => Promise.resolve(false));
    });

    act(() => {
      result.current.navigate("reports");
    });

    await waitFor(() => {
      expect(result.current.currentPage).toBe("home");
    });
  });

  it("allows navigation when guard resolves true", async () => {
    const { result } = renderHook(() => useNavigation(), { wrapper });

    act(() => {
      result.current.setNavigationGuard(() => Promise.resolve(true));
    });

    act(() => {
      result.current.navigate("ruleLibrary");
    });

    await waitFor(() => {
      expect(result.current.currentPage).toBe("ruleLibrary");
    });
  });

  it("clears guard when set to null", async () => {
    const { result } = renderHook(() => useNavigation(), { wrapper });

    act(() => {
      result.current.setNavigationGuard(() => Promise.resolve(false));
      result.current.setNavigationGuard(null);
    });

    act(() => {
      result.current.navigate("blueprint", { blueprintId: "bp-1" });
    });

    expect(result.current.currentPage).toBe("blueprint");
    expect(result.current.activeBlueprintId).toBe("bp-1");
  });

  it("syncs state on browser popstate", () => {
    const { result } = renderHook(() => useNavigation(), { wrapper });

    act(() => {
      result.current.navigate("blueprint", { blueprintId: "bp-a" });
    });

    window.history.replaceState(
      null,
      "",
      `/project/custom-apps/app/blueprint?cluster=test&${BLUEPRINT_ID_QUERY_PARAM}=bp-b`
    );

    act(() => {
      window.dispatchEvent(new PopStateEvent("popstate"));
    });

    expect(result.current.activeBlueprintId).toBe("bp-b");
  });

  it("restores blueprint navigation from Fusion initialState", async () => {
    connectToHostAppMock.mockResolvedValueOnce({
      api: createHostApiMock(),
      initialState: JSON.stringify({ page: "blueprint", blueprintId: "bp-from-host" }),
    });

    const { result } = renderHook(() => useNavigation(), { wrapper });

    await waitFor(() => {
      expect(result.current.currentPage).toBe("blueprint");
      expect(result.current.activeBlueprintId).toBe("bp-from-host");
    });
  });

  it("builds share URLs from live Fusion host config", async () => {
    const { result } = renderHook(() => useNavigation(), { wrapper });

    await waitFor(() => {
      const url = result.current.buildBlueprintShareUrl("bp-live");
      expect(url).toContain("https://acme.fusion.cognite.com/acme-dev/");
      expect(url).toContain("cluster=az-eastus-1.cognitedata.com");
      expect(url).toContain("customAppInternalState=");
    });
  });

  it("exposes the host API without calling it, as the real API is a callable proxy", async () => {
    const callableHostApi = Object.assign(vi.fn(), createHostApiMock());
    connectToHostAppMock.mockResolvedValueOnce({ api: callableHostApi, initialState: undefined });

    const { result } = renderHook(() => useHostAppApi(), { wrapper });

    await waitFor(() => {
      expect(result.current).toBe(callableHostApi);
    });
    expect(callableHostApi).not.toHaveBeenCalled();
  });

  it("throws when useNavigation is used outside NavigationProvider", () => {
    expect(() => renderHook(() => useNavigation())).toThrow(
      "useNavigation must be used within a NavigationProvider"
    );
  });
});
