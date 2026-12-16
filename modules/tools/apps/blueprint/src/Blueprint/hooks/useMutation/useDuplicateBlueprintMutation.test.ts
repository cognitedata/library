import useListBlueprints, {
  clearRememberedCreatedBlueprintsForTests,
  useListBlueprintsName,
} from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { pendingBlueprintOpsAtom } from "@/Blueprint/state";
import type { BlueprintReference, User } from "@/Blueprint/typings";
import { createMockCogniteClient, renderHookWithProviders } from "@/test-utils";
import { QueryClient } from "@tanstack/react-query";
import { act, waitFor } from "@testing-library/react";
import { useRecoilValue } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  type DuplicateBlueprintParams,
  useDuplicateBlueprintMutation,
} from "./useDuplicateBlueprintMutation";

const mockNavigate = vi.fn();
const { showToast, hideToast } = vi.hoisted(() => ({ showToast: vi.fn(), hideToast: vi.fn() }));

// The hook reads toasts from a module hook with no injection point; spies assert progress/rollback toasts.
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast, hideToast }),
}));

// Navigation is a module hook; the spy asserts the duplicate does not navigate away.
vi.mock("@/contexts/NavigationContext", () => ({
  useNavigation: () => ({ navigate: mockNavigate, currentPage: "home" as const }),
}));

describe("useDuplicateBlueprintMutation", () => {
  let queryClient: QueryClient;
  const currentUser: User = { email: "author@test.com", role: "editor", uid: "author-1" };

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
    showToast.mockReset();
    hideToast.mockClear();
    mockNavigate.mockClear();
    vi.restoreAllMocks();
    clearRememberedCreatedBlueprintsForTests();
  });

  const duplicateParams: DuplicateBlueprintParams = {
    sourceExternalId: "source-1",
    copyExternalId: "copy-uuid-1",
    name: "Copy of Alpha",
    visibility: "PRIVATE",
    accessRights: [],
  };

  it("inserts placeholder into cache, marks pending duplicating, and replaces with returned ref on success", async () => {
    const existingList: BlueprintReference[] = [
      {
        externalId: "source-1",
        name: "Alpha",
        lastOpened: 100,
        createdBy: currentUser,
      },
    ];
    queryClient.setQueryData([useListBlueprintsName], existingList);

    let resolveDuplicate: (ref: BlueprintReference) => void = () => {};
    const dupPromise = new Promise<BlueprintReference>((resolve) => {
      resolveDuplicate = resolve;
    });

    const duplicateFn = vi.fn().mockReturnValue(dupPromise);
    const blueprintService = { duplicate: duplicateFn } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(
      () => ({
        mutation: useDuplicateBlueprintMutation(),
        pendingOps: useRecoilValue(pendingBlueprintOpsAtom),
      }),
      {
        mockClient: createMockCogniteClient(),
        user: currentUser,
        blueprintService,
        queryClient,
      }
    );

    let mutatePromise: Promise<BlueprintReference> | undefined;
    act(() => {
      mutatePromise = result.current.mutation.mutateAsync(duplicateParams);
    });

    // On mutate:
    await waitFor(() => {
      // 1. Placeholder inserted into list cache
      const cacheDuring = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
      expect(cacheDuring).toHaveLength(2);
      const placeholder = cacheDuring?.find((bp) => bp.externalId === "copy-uuid-1");
      expect(placeholder).toBeDefined();
      expect(placeholder?.name).toBe("Copy of Alpha");
      expect(placeholder?.createdBy).toEqual(currentUser);
      expect(placeholder?.visibility).toBe("PRIVATE");

      // 2. Pending duplicating set has copyExternalId
      expect(result.current.pendingOps.duplicating).toContain("copy-uuid-1");
    });
    // The progress toast belongs to BlueprintOpsProgressToasts, not the hook.
    expect(showToast).not.toHaveBeenCalled();

    // Complete mutation successfully
    const returnedRef: BlueprintReference = {
      externalId: "copy-uuid-1",
      name: "Copy of Alpha",
      lastOpened: 200,
      createdBy: currentUser,
      visibility: "PRIVATE",
    };

    await act(async () => {
      resolveDuplicate(returnedRef);
      await mutatePromise;
    });

    expect(duplicateFn).toHaveBeenCalledWith("source-1", {
      name: "Copy of Alpha",
      visibility: "PRIVATE",
      accessRights: [],
      externalId: "copy-uuid-1",
    });

    // On success:
    // 1. Placeholder replaced with returned ref
    const cacheAfter = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    const finalItem = cacheAfter?.find((bp) => bp.externalId === "copy-uuid-1");
    expect(finalItem?.lastOpened).toBe(200);

    // 2. Removed from pending duplicating
    expect(result.current.pendingOps.duplicating).not.toContain("copy-uuid-1");

    // 3. Success toast shown with action
    expect(showToast).toHaveBeenCalledWith(
      expect.objectContaining({
        title: "Blueprint duplicated",
        message: '"Copy of Alpha" is ready.',
        variant: "success",
        action: expect.objectContaining({
          label: "Open",
          onClick: expect.any(Function),
        }),
      })
    );

    // Clicking toast action navigates to the duplicate
    const toastCall = showToast.mock.calls.find(
      ([call]) => call.title === "Blueprint duplicated"
    )?.[0];
    toastCall?.action?.onClick();
    expect(mockNavigate).toHaveBeenCalledWith("blueprint", { blueprintId: "copy-uuid-1" });
  });

  it("removes placeholder, clears pending, and shows error toast on failure", async () => {
    const existingList: BlueprintReference[] = [
      {
        externalId: "source-1",
        name: "Alpha",
        lastOpened: 100,
        createdBy: currentUser,
      },
    ];
    queryClient.setQueryData([useListBlueprintsName], existingList);

    const duplicateFn = vi.fn().mockRejectedValue(new Error("Storage quota exceeded"));
    const blueprintService = { duplicate: duplicateFn } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(
      () => ({
        mutation: useDuplicateBlueprintMutation(),
        pendingOps: useRecoilValue(pendingBlueprintOpsAtom),
      }),
      {
        mockClient: createMockCogniteClient(),
        user: currentUser,
        blueprintService,
        queryClient,
      }
    );

    await act(async () => {
      try {
        await result.current.mutation.mutateAsync(duplicateParams);
      } catch {
        // expected
      }
    });

    // Placeholder is removed from cache
    const cacheAfter = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    expect(cacheAfter?.find((bp) => bp.externalId === "copy-uuid-1")).toBeUndefined();

    // Removed from pending
    expect(result.current.pendingOps.duplicating).not.toContain("copy-uuid-1");

    expect(showToast).toHaveBeenCalledWith({
      title: "Couldn't duplicate the blueprint",
      message: "Storage quota exceeded",
      variant: "error",
    });
  });

  it("with no list cached, leaves the cache empty on success", async () => {
    const copy: BlueprintReference = {
      externalId: "copy-uuid-1",
      name: "Copy of Alpha",
      lastOpened: 200,
      createdBy: currentUser,
    };
    const blueprintService = {
      duplicate: vi.fn().mockResolvedValue(copy),
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useDuplicateBlueprintMutation(), {
      mockClient: createMockCogniteClient(),
      user: currentUser,
      blueprintService,
      queryClient,
    });

    await act(async () => {
      await result.current.mutateAsync(duplicateParams);
    });

    expect(queryClient.getQueryData([useListBlueprintsName])).toBeUndefined();
  });

  it("keeps the placeholder through a list refetch while the copy is written, drops it on failure", async () => {
    const existing: BlueprintReference = {
      externalId: "source-1",
      name: "Alpha",
      lastOpened: 100,
      createdBy: currentUser,
    };
    let rejectDuplicate: (error: Error) => void = () => {};
    const duplicateFn = vi.fn().mockReturnValue(
      new Promise<BlueprintReference>((_resolve, reject) => {
        rejectDuplicate = reject;
      })
    );
    const list = vi.fn().mockResolvedValue([existing]);
    const blueprintService = { duplicate: duplicateFn, list } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(
      () => ({ mutation: useDuplicateBlueprintMutation(), list: useListBlueprints() }),
      { mockClient: createMockCogniteClient(), user: currentUser, blueprintService, queryClient }
    );
    await waitFor(() => expect(result.current.list.isSuccess).toBe(true));

    let mutatePromise: Promise<BlueprintReference> | undefined;
    act(() => {
      mutatePromise = result.current.mutation.mutateAsync({
        ...duplicateParams,
        copyExternalId: "copy-pending",
      });
    });
    await waitFor(() => expect(duplicateFn).toHaveBeenCalled());

    const listedIds = async () =>
      (await result.current.list.refetch()).data?.map((bp) => bp.externalId);
    let ids: string[] | undefined;
    await act(async () => {
      ids = await listedIds();
    });
    expect(ids).toEqual(["copy-pending", "source-1"]);

    await act(async () => {
      rejectDuplicate(new Error("boom"));
      await mutatePromise?.catch(() => undefined);
    });
    expect(showToast).toHaveBeenCalledWith(expect.objectContaining({ variant: "error" }));
    await act(async () => {
      ids = await listedIds();
    });
    expect(ids).toEqual(["source-1"]);
  });
});
