import {
  clearRememberedRecentlyDeletedForTests,
  useListDeletedBlueprintsName,
} from "@/Blueprint/hooks/useQuery/useListDeletedBlueprintsQuery";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { pendingBlueprintOpsAtom } from "@/Blueprint/state";
import type { BlueprintReference } from "@/Blueprint/typings";
import { createMockCogniteClient, renderHookWithProviders } from "@/test-utils";
import { QueryClient } from "@tanstack/react-query";
import { act, waitFor } from "@testing-library/react";
import { useRecoilValue } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { useDeleteBlueprintPermanentlyMutation } from "./useDeleteBlueprintPermanentlyMutation";

const { showToast } = vi.hoisted(() => ({ showToast: vi.fn() }));

// Consumed via direct hook import; stubbed to capture toast notifications without provider tree.
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast, hideToast: vi.fn() }),
}));

const deleted = (externalId: string, name: string): BlueprintReference => ({
  externalId,
  name,
  lastOpened: 0,
  createdBy: { email: "u@test.com", role: "editor" },
  isArchived: true,
});

function render(queryClient: QueryClient, del: () => Promise<void>) {
  const blueprintService = { delete: vi.fn(del), archive: vi.fn() } as unknown as IBlueprintService;
  const view = renderHookWithProviders(
    () => ({
      mutation: useDeleteBlueprintPermanentlyMutation(),
      pendingOps: useRecoilValue(pendingBlueprintOpsAtom),
    }),
    {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
      user: { email: "u@test.com", role: "editor" },
    }
  );
  return { ...view, blueprintService };
}

const listedIds = (queryClient: QueryClient) =>
  queryClient
    .getQueryData<BlueprintReference[]>([useListDeletedBlueprintsName])
    ?.map((bp) => bp.externalId);

describe("useDeleteBlueprintPermanentlyMutation", () => {
  let queryClient: QueryClient;

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
    showToast.mockReset();
    clearRememberedRecentlyDeletedForTests();
  });

  it("runs the permanent delete in the background and drops the row at once", async () => {
    queryClient.setQueryData(
      [useListDeletedBlueprintsName],
      [deleted("bp-1", "One"), deleted("bp-2", "Two")]
    );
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
      pending = result.current.mutation.mutateAsync("bp-1");
    });
    await waitFor(() => {
      expect(result.current.pendingOps.deleting).toContain("bp-1");
      expect(listedIds(queryClient)).toEqual(["bp-2"]);
    });
    await act(async () => {
      finish();
      await pending;
    });

    expect(blueprintService.delete).toHaveBeenCalledWith("bp-1");
    expect(blueprintService.archive).not.toHaveBeenCalled();
    expect(result.current.pendingOps.deleting).not.toContain("bp-1");
    expect(showToast).toHaveBeenCalledWith({
      title: 'Deleted "One" permanently',
      variant: "delete",
    });
  });

  it("puts the row back and explains when the delete fails", async () => {
    queryClient.setQueryData([useListDeletedBlueprintsName], [deleted("bp-1", "One")]);
    const { result } = render(queryClient, () => Promise.reject(new Error("timeout")));

    await act(async () => {
      await result.current.mutation.mutateAsync("bp-1").catch(() => undefined);
    });

    expect(listedIds(queryClient)).toEqual(["bp-1"]);
    expect(showToast).toHaveBeenCalledWith({
      title: "Failed to delete blueprint permanently: timeout",
      variant: "error",
    });
    expect(result.current.pendingOps.deleting).not.toContain("bp-1");
  });
});
