import { getBlueprintArchivedStateQueryKey } from "@/Blueprint/hooks/useQuery/useBlueprintArchivedStateQuery";
import { getFetchBlueprintDefinitionQueryKey } from "@/Blueprint/hooks/useQuery/useFetchBlueprintDefinitionQuery";
import {
  clearRememberedCreatedBlueprintsForTests,
  useListBlueprintsName,
} from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import {
  clearRememberedRecentlyDeletedForTests,
  useListDeletedBlueprintsName,
} from "@/Blueprint/hooks/useQuery/useListDeletedBlueprintsQuery";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintReference } from "@/Blueprint/typings";
import { createMockCogniteClient, renderHookWithProviders } from "@/test-utils";
import { QueryClient } from "@tanstack/react-query";
import { act, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { useRestoreBlueprintMutation } from "./useRestoreBlueprintMutation";

const { showToast } = vi.hoisted(() => ({ showToast: vi.fn() }));

// Consumed via direct hook import; stubbed to capture toast notifications without provider tree.
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast, hideToast: vi.fn() }),
}));

const deletedRef: BlueprintReference = {
  externalId: "bp-1",
  name: "One",
  lastOpened: 5,
  createdBy: { email: "u@test.com", role: "editor" },
  isArchived: true,
  deletedAt: 10,
  deletedBy: { email: "u@test.com", role: "editor" },
};
const otherDeleted: BlueprintReference = { ...deletedRef, externalId: "bp-2", name: "Two" };

function render(queryClient: QueryClient, restore: () => Promise<void>) {
  const blueprintService = { restore: vi.fn(restore) } as unknown as IBlueprintService;
  const view = renderHookWithProviders(() => useRestoreBlueprintMutation(), {
    mockClient: createMockCogniteClient(),
    blueprintService,
    queryClient,
  });
  return { ...view, blueprintService };
}

describe("useRestoreBlueprintMutation", () => {
  let queryClient: QueryClient;

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
    showToast.mockReset();
    clearRememberedCreatedBlueprintsForTests();
    clearRememberedRecentlyDeletedForTests();
  });

  it("moves the row from Recently deleted back to the blueprints", async () => {
    queryClient.setQueryData([useListDeletedBlueprintsName], [deletedRef, otherDeleted]);
    queryClient.setQueryData([useListBlueprintsName], []);
    queryClient.setQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"), { stale: true });
    let finish: () => void = () => {};
    const { result, blueprintService } = render(
      queryClient,
      () =>
        new Promise<void>((resolve) => {
          finish = resolve;
        })
    );

    let pending: Promise<void> | undefined;
    act(() => {
      pending = result.current.mutateAsync(deletedRef);
    });
    await waitFor(() =>
      expect(
        queryClient
          .getQueryData<BlueprintReference[]>([useListDeletedBlueprintsName])
          ?.map((bp) => bp.externalId)
      ).toEqual(["bp-2"])
    );
    await act(async () => {
      finish();
      await pending;
    });

    expect(blueprintService.restore).toHaveBeenCalledWith("bp-1");
    const restored = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    expect(restored).toEqual([
      { externalId: "bp-1", name: "One", lastOpened: 5, createdBy: deletedRef.createdBy },
    ]);
    expect(queryClient.getQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"))).toBeUndefined();
    expect(showToast).toHaveBeenCalledWith({ title: 'Restored "One"', variant: "success" });
  });

  it("refreshes the deleted-state check, so the notice gives way to the blueprint", async () => {
    const archived = { archived: true, blueprint: deletedRef };
    queryClient.setQueryData(getBlueprintArchivedStateQueryKey("bp-1"), archived);
    queryClient.setQueryData(getBlueprintArchivedStateQueryKey("bp-2"), archived);
    const { result } = render(queryClient, () => Promise.resolve());

    await act(async () => {
      await result.current.mutateAsync(deletedRef);
    });

    expect(
      queryClient.getQueryState(getBlueprintArchivedStateQueryKey("bp-1"))?.isInvalidated
    ).toBe(true);
    expect(
      queryClient.getQueryState(getBlueprintArchivedStateQueryKey("bp-2"))?.isInvalidated
    ).toBe(false);
  });

  it("leaves the deleted-state check alone when the restore fails", async () => {
    queryClient.setQueryData(getBlueprintArchivedStateQueryKey("bp-1"), {
      archived: true,
      blueprint: deletedRef,
    });
    const { result } = render(queryClient, () => Promise.reject(new Error("no access")));

    await act(async () => {
      await result.current.mutateAsync(deletedRef).catch(() => undefined);
    });

    expect(
      queryClient.getQueryState(getBlueprintArchivedStateQueryKey("bp-1"))?.isInvalidated
    ).toBe(false);
  });

  it("puts the row back and explains when the restore fails", async () => {
    queryClient.setQueryData([useListDeletedBlueprintsName], [deletedRef, otherDeleted]);
    const { result } = render(queryClient, () => Promise.reject(new Error("no access")));

    await act(async () => {
      await result.current.mutateAsync(deletedRef).catch(() => undefined);
    });

    expect(
      queryClient
        .getQueryData<BlueprintReference[]>([useListDeletedBlueprintsName])
        ?.map((bp) => bp.externalId)
    ).toEqual(["bp-1", "bp-2"]);
    expect(showToast).toHaveBeenCalledWith({
      title: "Failed to restore blueprint: no access",
      variant: "error",
    });
  });
});
