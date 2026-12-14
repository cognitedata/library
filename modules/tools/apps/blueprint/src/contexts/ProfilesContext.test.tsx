import { ServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { IBlueprintDMSServiceStatic } from "@/Blueprint/service/IBlueprintDMSService";
import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import {
  ProfilesProvider,
  resolveProfileDisplayName,
  useProfilesMap,
} from "@/contexts/ProfilesContext";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";

function createWrapper(client: CogniteClient) {
  const qc = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });

  return function Wrapper({ children }: { children: ReactNode }) {
    return (
      <QueryClientProvider client={qc}>
        <ServiceContext.Provider
          value={{
            client,
            user: undefined,
            blueprintService: undefined,
            dmsService: BlueprintDMSService as IBlueprintDMSServiceStatic,
          }}
        >
          <ProfilesProvider>{children}</ProfilesProvider>
        </ServiceContext.Provider>
      </QueryClientProvider>
    );
  };
}

describe("ProfilesContext", () => {
  it("builds email → displayName map from profiles.list", async () => {
    const autoPagingToArray = vi.fn().mockResolvedValue([
      { email: "Alice@Test.com", displayName: " Alice " },
      { email: "bob@test.com", displayName: "" },
    ]);
    const client = createMockCogniteClient({
      profiles: {
        list: vi.fn().mockReturnValue({ autoPagingToArray }),
      } as unknown as CogniteClient["profiles"],
    });

    const { result } = renderHook(() => useProfilesMap(), {
      wrapper: createWrapper(client),
    });

    await waitFor(() => {
      expect(result.current.get("alice@test.com")).toBe("Alice");
    });
    expect(result.current.get("bob@test.com")).toBe("bob@test.com");
  });

  it("returns empty map when profiles.list throws", async () => {
    const client = createMockCogniteClient({
      profiles: {
        list: vi.fn().mockReturnValue({
          autoPagingToArray: vi.fn().mockRejectedValue(new Error("forbidden")),
        }),
      } as unknown as CogniteClient["profiles"],
    });

    const { result } = renderHook(() => useProfilesMap(), {
      wrapper: createWrapper(client),
    });

    await waitFor(() => {
      expect(result.current.size).toBe(0);
    });
  });
});

describe("resolveProfileDisplayName", () => {
  const map = new Map([["alice@test.com", "Alice Example"]]);

  it("returns empty string for blank email", () => {
    expect(resolveProfileDisplayName(undefined, map)).toBe("");
    expect(resolveProfileDisplayName("  ", map)).toBe("");
  });

  it("returns mapped display name when present", () => {
    expect(resolveProfileDisplayName("Alice@Test.com", map)).toBe("Alice Example");
  });

  it("falls back to raw email when not in map", () => {
    expect(resolveProfileDisplayName("unknown@test.com", map)).toBe("unknown@test.com");
  });
});
