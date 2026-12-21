import { useListBlueprintsName } from "@/Blueprint/hooks/useQuery/blueprintQueryKeys";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintReference } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { QueryClient } from "@tanstack/react-query";
import { waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import useListBlueprints, {
  clearRememberedCreatedBlueprintsForTests,
} from "./useListBlueprintsQuery";

describe("useListBlueprintsQuery", () => {
  beforeEach(() => {
    clearRememberedCreatedBlueprintsForTests();
    vi.restoreAllMocks();
  });

  it("does not run when blueprintService is undefined and returns references when present", async () => {
    const idle = renderHookWithProviders(() => useListBlueprints(), {
      mockClient: createMockCogniteClient(),
    });
    expect(idle.result.current.fetchStatus).toBe("idle");

    const refs: BlueprintReference[] = [
      {
        externalId: "bp1",
        name: "One",
        lastOpened: 0,
        createdBy: { email: "u@test.com", role: "editor" },
      },
    ];
    const list = vi.fn().mockResolvedValue(refs);
    const { result } = renderHookWithProviders(() => useListBlueprints(), {
      mockClient: createMockCogniteClient(),
      blueprintService: { list } as unknown as IBlueprintService,
    });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data).toEqual(refs);
  });

  it("keeps a newer cached last-edited time when DMS returns a stale one", async () => {
    const stale: BlueprintReference[] = [
      {
        externalId: "bp1",
        name: "One",
        lastOpened: 100,
        createdBy: { email: "u@test.com", role: "editor" },
      },
    ];
    const queryClient = new QueryClient();
    queryClient.setQueryData([useListBlueprintsName], [{ ...stale[0], lastOpened: 500 }]);
    const { result } = renderHookWithProviders(() => useListBlueprints(), {
      mockClient: createMockCogniteClient(),
      blueprintService: { list: vi.fn().mockResolvedValue(stale) } as unknown as IBlueprintService,
      queryClient,
    });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data?.[0]?.lastOpened).toBe(500);
  });
});
