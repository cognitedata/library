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
  forgetDeletedBlueprint,
  rememberCreatedBlueprint,
  rememberDeletedBlueprint,
} from "./useListBlueprintsQuery";

describe("useListBlueprintsQuery", () => {
  beforeEach(() => {
    clearRememberedCreatedBlueprintsForTests();
    vi.restoreAllMocks();
  });

  it("does not run when blueprintService is undefined", () => {
    const { result } = renderHookWithProviders(() => useListBlueprints(), {
      mockClient: createMockCogniteClient(),
    });

    expect(result.current.fetchStatus).toBe("idle");
    expect(result.current.isFetching).toBe(false);
  });

  it("calls blueprintService.list and returns references", async () => {
    const refs: BlueprintReference[] = [
      {
        externalId: "bp1",
        name: "One",
        lastOpened: 0,
        createdBy: { email: "u@test.com", role: "editor" },
      },
    ];

    const list = vi.fn().mockResolvedValue(refs);
    const blueprintService = { list } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useListBlueprints(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
    });

    await waitFor(() => {
      expect(result.current.isSuccess).toBe(true);
    });

    expect(list).toHaveBeenCalledTimes(1);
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
      {
        externalId: "bp2",
        name: "Two",
        lastOpened: 900,
        createdBy: { email: "u@test.com", role: "editor" },
      },
    ];
    const list = vi.fn().mockResolvedValue(stale);
    const blueprintService = { list } as unknown as IBlueprintService;
    const queryClient = new QueryClient();
    queryClient.setQueryData(
      [useListBlueprintsName],
      [
        { ...stale[0], lastOpened: 500 },
        { ...stale[1], lastOpened: 800 },
      ]
    );

    const { result } = renderHookWithProviders(() => useListBlueprints(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });

    await waitFor(() => expect(list).toHaveBeenCalled());
    await waitFor(() => {
      expect(result.current.data?.map((bp) => bp.lastOpened)).toEqual([500, 900]);
    });
  });

  it("keeps a remembered ref missing from a lagging fetch within 60 s and drops it after", async () => {
    const startTime = 1_000_000;
    const dateSpy = vi.spyOn(Date, "now").mockReturnValue(startTime);

    const rememberedRef: BlueprintReference = {
      externalId: "bp-newly-duplicated",
      name: "Copy of Bridge",
      lastOpened: startTime,
      createdBy: { email: "u@test.com", role: "editor" },
    };
    rememberCreatedBlueprint(rememberedRef);

    // Server returns list that does NOT include the newly duplicated blueprint yet
    const serverList: BlueprintReference[] = [
      {
        externalId: "bp-existing",
        name: "Existing Bridge",
        lastOpened: 500,
        createdBy: { email: "u@test.com", role: "editor" },
      },
    ];

    const list = vi.fn().mockResolvedValue(serverList);
    const blueprintService = { list } as unknown as IBlueprintService;

    // 1. Within 60 seconds (at startTime + 30s)
    dateSpy.mockReturnValue(startTime + 30_000);
    const queryClient1 = new QueryClient();

    const { result: result1 } = renderHookWithProviders(() => useListBlueprints(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient: queryClient1,
    });

    await waitFor(() => expect(result1.current.isSuccess).toBe(true));
    expect(result1.current.data?.map((bp) => bp.externalId)).toContain("bp-newly-duplicated");
    expect(result1.current.data).toHaveLength(2);

    // 2. After 60 seconds (at startTime + 65s)
    dateSpy.mockReturnValue(startTime + 65_000);
    const queryClient2 = new QueryClient();

    const { result: result2 } = renderHookWithProviders(() => useListBlueprints(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient: queryClient2,
    });

    await waitFor(() => expect(result2.current.isSuccess).toBe(true));
    expect(result2.current.data?.map((bp) => bp.externalId)).not.toContain("bp-newly-duplicated");
    expect(result2.current.data?.map((bp) => bp.externalId)).toEqual(["bp-existing"]);
  });

  it("keeps a pending copy past 60 s and leaves out blueprints being deleted", async () => {
    const startTime = 1_000_000;
    const dateSpy = vi.spyOn(Date, "now").mockReturnValue(startTime);
    const owner = { email: "u@test.com", role: "editor" as const };
    rememberCreatedBlueprint(
      { externalId: "bp-copy", name: "Copy of A", lastOpened: startTime, createdBy: owner },
      { pending: true }
    );
    rememberDeletedBlueprint("bp-deleting", { pending: true });
    rememberDeletedBlueprint("bp-deleted");
    forgetDeletedBlueprint("bp-failed-delete");

    const serverList: BlueprintReference[] = [
      { externalId: "bp-a", name: "A", lastOpened: 500, createdBy: owner },
      { externalId: "bp-deleting", name: "Going", lastOpened: 400, createdBy: owner },
      { externalId: "bp-deleted", name: "Gone", lastOpened: 300, createdBy: owner },
    ];
    const blueprintService = {
      list: vi.fn().mockResolvedValue(serverList),
    } as unknown as IBlueprintService;

    dateSpy.mockReturnValue(startTime + 30_000);
    const { result } = renderHookWithProviders(() => useListBlueprints(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient: new QueryClient(),
    });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data?.map((bp) => bp.externalId)).toEqual(["bp-copy", "bp-a"]);

    // Long after: the pending ones stay, the settled delete has expired.
    dateSpy.mockReturnValue(startTime + 120_000);
    const { result: later } = renderHookWithProviders(() => useListBlueprints(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient: new QueryClient(),
    });
    await waitFor(() => expect(later.current.isSuccess).toBe(true));
    expect(later.current.data?.map((bp) => bp.externalId)).toEqual([
      "bp-copy",
      "bp-a",
      "bp-deleted",
    ]);
  });

  it("surfaces error when list rejects", async () => {
    const list = vi.fn().mockRejectedValue(new Error("list failed"));
    const blueprintService = { list } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useListBlueprints(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
    });

    await waitFor(() => expect(result.current.isError).toBe(true));
    expect(String(result.current.error?.message)).toContain("list failed");
  });
});
