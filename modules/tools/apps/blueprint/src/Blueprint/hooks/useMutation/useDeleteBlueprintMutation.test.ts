import { getFetchBlueprintDefinitionQueryKey } from "@/Blueprint/hooks/useQuery/useFetchBlueprintDefinitionQuery";
import useListBlueprints, {
  clearRememberedCreatedBlueprintsForTests,
  useListBlueprintsName,
} from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import {
  clearRememberedRecentlyDeletedForTests,
  useListDeletedBlueprints,
} from "@/Blueprint/hooks/useQuery/useListDeletedBlueprintsQuery";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { pendingBlueprintOpsAtom } from "@/Blueprint/state";
import type { BlueprintReference, User } from "@/Blueprint/typings";
import { buildDraftScope } from "@/Blueprint/utils/pending-save/draft-adopt";
import { getDraftStore } from "@/Blueprint/utils/pending-save/draft-store";
import { createMockCogniteClient, renderHookWithProviders } from "@/test-utils";
import { QueryClient } from "@tanstack/react-query";
import { act, waitFor } from "@testing-library/react";
import { useRecoilValue } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";
import useDeleteBlueprintMutation from "./useDeleteBlueprintMutation";

const { showToast, hideToast } = vi.hoisted(() => ({ showToast: vi.fn(), hideToast: vi.fn() }));

// Consumed via direct hook import; stubbed to capture toast notifications without provider tree.
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast, hideToast }),
}));

describe("useDeleteBlueprintMutation", () => {
  let queryClient: QueryClient;

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
    showToast.mockReset();
    hideToast.mockClear();
    vi.restoreAllMocks();
    clearRememberedCreatedBlueprintsForTests();
    clearRememberedRecentlyDeletedForTests();
  });

  it("optimistically removes blueprint from list and sets pending deleting", async () => {
    const refs: BlueprintReference[] = [
      { externalId: "bp-1", name: "One", lastOpened: 0, createdBy: { email: "u", role: "editor" } },
      { externalId: "bp-2", name: "Two", lastOpened: 0, createdBy: { email: "u", role: "editor" } },
    ];
    queryClient.setQueryData([useListBlueprintsName], refs);

    let resolveDelete: () => void = () => {};
    const delPromise = new Promise<void>((resolve) => {
      resolveDelete = resolve;
    });
    const del = vi.fn().mockReturnValue(delPromise);
    const permanentDelete = vi.fn();
    const blueprintService = {
      archive: del,
      delete: permanentDelete,
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(
      () => ({
        mutation: useDeleteBlueprintMutation(),
        pendingOps: useRecoilValue(pendingBlueprintOpsAtom),
      }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService,
        queryClient,
      }
    );

    let mutatePromise: Promise<void> | undefined;
    act(() => {
      mutatePromise = result.current.mutation.mutateAsync("bp-1");
    });

    // During in-flight delete: pending deleting has "bp-1", row is optimistically removed. The
    // progress toast belongs to BlueprintOpsProgressToasts, not the hook.
    await waitFor(() => {
      expect(result.current.pendingOps.deleting).toContain("bp-1");
      const listDuring = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
      expect(listDuring?.map((b) => b.externalId)).toEqual(["bp-2"]);
    });
    expect(showToast).not.toHaveBeenCalled();

    // Resolve deletion
    await act(async () => {
      resolveDelete();
      await mutatePromise;
    });

    expect(del).toHaveBeenCalledWith("bp-1");
    expect(permanentDelete).not.toHaveBeenCalled();
    const listAfter = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    expect(listAfter?.map((b) => b.externalId)).toEqual(["bp-2"]);
    expect(result.current.pendingOps.deleting).not.toContain("bp-1");
    expect(showToast).toHaveBeenCalledWith({
      title: 'Deleted "One"',
      message: "You can restore it from Recently deleted.",
      variant: "delete",
    });
  });

  it("drops the cached blueprint definition once the delete succeeded, so no editable copy is shown", async () => {
    const definitionKey = getFetchBlueprintDefinitionQueryKey("bp-1");
    queryClient.setQueryData(definitionKey, { definition: { externalId: "bp-1" } });
    queryClient.setQueryData(getFetchBlueprintDefinitionQueryKey("bp-2"), { definition: {} });
    const blueprintService = {
      archive: vi.fn().mockResolvedValue(undefined),
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useDeleteBlueprintMutation(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });
    await act(async () => {
      await result.current.mutateAsync("bp-1");
    });

    expect(queryClient.getQueryData(definitionKey)).toBeUndefined();
    expect(queryClient.getQueryData(getFetchBlueprintDefinitionQueryKey("bp-2"))).toBeDefined();
  });

  it("keeps the cached blueprint definition when the delete fails", async () => {
    const definitionKey = getFetchBlueprintDefinitionQueryKey("bp-1");
    queryClient.setQueryData(definitionKey, { definition: { externalId: "bp-1" } });
    const blueprintService = {
      archive: vi.fn().mockRejectedValue(new Error("no")),
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useDeleteBlueprintMutation(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });
    await act(async () => {
      await result.current.mutateAsync("bp-1").catch(() => undefined);
    });

    expect(queryClient.getQueryData(definitionKey)).toBeDefined();
  });

  it("shows a deleted row in Recently deleted even when the list fetch lags behind", async () => {
    const refs: BlueprintReference[] = [
      { externalId: "bp-1", name: "One", lastOpened: 0, createdBy: { email: "u", role: "editor" } },
    ];
    queryClient.setQueryData([useListBlueprintsName], refs);
    const user: User = { email: "me@test.com", role: "editor" };
    const blueprintService = {
      archive: vi.fn().mockResolvedValue(undefined),
      listRecentlyDeleted: vi.fn().mockResolvedValue([]),
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useDeleteBlueprintMutation(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
      user,
    });
    await act(async () => {
      await result.current.mutateAsync("bp-1");
    });

    const { result: bin } = renderHookWithProviders(() => useListDeletedBlueprints(true), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
      user,
    });
    await waitFor(() => expect(bin.current.isSuccess).toBe(true));
    expect(bin.current.data).toEqual([
      expect.objectContaining({
        externalId: "bp-1",
        isArchived: true,
        deletedBy: user,
        deletedAt: expect.any(Number),
      }),
    ]);
  });

  it("rolls back list on delete failure and shows error toast", async () => {
    const refs: BlueprintReference[] = [
      { externalId: "bp-1", name: "One", lastOpened: 0, createdBy: { email: "u", role: "editor" } },
    ];
    queryClient.setQueryData([useListBlueprintsName], refs);

    const blueprintService = {
      archive: vi.fn().mockRejectedValue(new Error("delete failed")),
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(
      () => ({
        mutation: useDeleteBlueprintMutation(),
        pendingOps: useRecoilValue(pendingBlueprintOpsAtom),
      }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService,
        queryClient,
      }
    );

    await act(async () => {
      try {
        await result.current.mutation.mutateAsync("bp-1");
      } catch {
        // expected
      }
    });

    expect(queryClient.getQueryData([useListBlueprintsName])).toEqual(refs);
    expect(showToast).toHaveBeenCalledWith({
      title: "Failed to delete blueprint: delete failed",
      variant: "error",
    });
    expect(result.current.pendingOps.deleting).not.toContain("bp-1");
  });

  it("a failed delete puts back only its own row", async () => {
    const owner = { email: "u", role: "editor" as const };
    const refs: BlueprintReference[] = [
      { externalId: "bp-1", name: "One", lastOpened: 0, createdBy: owner },
      { externalId: "bp-2", name: "Two", lastOpened: 0, createdBy: owner },
      { externalId: "bp-3", name: "Three", lastOpened: 0, createdBy: owner },
    ];
    queryClient.setQueryData([useListBlueprintsName], refs);

    let rejectFirst: (error: Error) => void = () => {};
    const del = vi
      .fn()
      .mockReturnValueOnce(
        new Promise<void>((_resolve, reject) => {
          rejectFirst = reject;
        })
      )
      .mockReturnValueOnce(new Promise<void>(() => {}));
    const blueprintService = { archive: del } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useDeleteBlueprintMutation(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });

    let first: Promise<void> | undefined;
    act(() => {
      first = result.current.mutateAsync("bp-2");
    });
    await waitFor(() => expect(del).toHaveBeenCalledTimes(1));
    act(() => {
      void result.current.mutateAsync("bp-3").catch(() => undefined);
    });
    await waitFor(() => expect(del).toHaveBeenCalledTimes(2));

    await act(async () => {
      rejectFirst(new Error("delete failed"));
      await first?.catch(() => undefined);
    });

    const list = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    expect(list?.map((b) => b.externalId)).toEqual(["bp-1", "bp-2"]);
  });

  it("a list fetch during the delete (Home mounting) leaves the row out; a failure brings it back", async () => {
    const owner = { email: "u", role: "editor" as const };
    const refs: BlueprintReference[] = [
      { externalId: "bp-in-sheet", name: "Sheet", lastOpened: 0, createdBy: owner },
      { externalId: "bp-other", name: "Other", lastOpened: 0, createdBy: owner },
    ];
    let rejectDelete: (error: Error) => void = () => {};
    const blueprintService = {
      archive: vi.fn().mockReturnValue(
        new Promise<void>((_resolve, reject) => {
          rejectDelete = reject;
        })
      ),
      list: vi.fn().mockResolvedValue(refs),
    } as unknown as IBlueprintService;

    // Opened straight from a link: no list in the cache when the delete starts.
    const { result } = renderHookWithProviders(() => useDeleteBlueprintMutation(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });
    let mutatePromise: Promise<void> | undefined;
    act(() => {
      mutatePromise = result.current.mutateAsync("bp-in-sheet");
    });
    await waitFor(() => expect(blueprintService.archive).toHaveBeenCalled());

    const { result: home } = renderHookWithProviders(() => useListBlueprints(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });
    await waitFor(() => expect(home.current.isSuccess).toBe(true));
    expect(home.current.data?.map((b) => b.externalId)).toEqual(["bp-other"]);

    await act(async () => {
      rejectDelete(new Error("delete failed"));
      await mutatePromise?.catch(() => undefined);
    });
    await waitFor(() =>
      expect(home.current.data?.map((b) => b.externalId)).toEqual(["bp-in-sheet", "bp-other"])
    );
  });

  it("removes drafts on success only", async () => {
    const refs: BlueprintReference[] = [
      { externalId: "bp-1", name: "One", lastOpened: 0, createdBy: { email: "u", role: "editor" } },
    ];
    queryClient.setQueryData([useListBlueprintsName], refs);

    const removeAllSpy = vi
      .spyOn(getDraftStore(), "removeAllForBlueprint")
      .mockResolvedValue(undefined);

    const mockClient = createMockCogniteClient();
    const user: User = { email: "u@test.com", role: "editor", uid: "u123" };
    const expectedScope = buildDraftScope(mockClient, user);

    const blueprintService = {
      archive: vi.fn().mockResolvedValue(undefined),
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useDeleteBlueprintMutation(), {
      mockClient,
      user,
      blueprintService,
      queryClient,
    });

    await act(async () => {
      await result.current.mutateAsync("bp-1");
    });

    expect(removeAllSpy).toHaveBeenCalledWith(expectedScope, "bp-1");
  });

  it("does not remove drafts when delete fails", async () => {
    const refs: BlueprintReference[] = [
      { externalId: "bp-1", name: "One", lastOpened: 0, createdBy: { email: "u", role: "editor" } },
    ];
    queryClient.setQueryData([useListBlueprintsName], refs);

    const removeAllSpy = vi
      .spyOn(getDraftStore(), "removeAllForBlueprint")
      .mockResolvedValue(undefined);

    const blueprintService = {
      archive: vi.fn().mockRejectedValue(new Error("delete network error")),
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useDeleteBlueprintMutation(), {
      mockClient: createMockCogniteClient(),
      user: { email: "u@test.com", role: "editor" },
      blueprintService,
      queryClient,
    });

    await act(async () => {
      try {
        await result.current.mutateAsync("bp-1");
      } catch {
        // expected
      }
    });

    expect(removeAllSpy).not.toHaveBeenCalled();
  });
});
