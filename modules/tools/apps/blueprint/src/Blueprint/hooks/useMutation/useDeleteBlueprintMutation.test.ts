import { getFetchBlueprintDefinitionQueryKey } from "@/Blueprint/hooks/useQuery/useFetchBlueprintDefinitionQuery";
import {
  clearRememberedCreatedBlueprintsForTests,
  useListBlueprintsName,
} from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import { clearRememberedRecentlyDeletedForTests } from "@/Blueprint/hooks/useQuery/useListDeletedBlueprintsQuery";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { pendingBlueprintOpsAtom } from "@/Blueprint/state";
import type { BlueprintReference } from "@/Blueprint/typings";
import { createMockCogniteClient, renderHookWithProviders } from "@/test-utils";
import { QueryClient } from "@tanstack/react-query";
import { act, waitFor } from "@testing-library/react";
import { useRecoilValue } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";
import useDeleteBlueprintMutation from "./useDeleteBlueprintMutation";

const { showToast, hideToast } = vi.hoisted(() => ({ showToast: vi.fn(), hideToast: vi.fn() }));
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast, hideToast }),
}));

describe("useDeleteBlueprintMutation", () => {
  let queryClient: QueryClient;

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
    showToast.mockReset();
    hideToast.mockClear();
    clearRememberedCreatedBlueprintsForTests();
    clearRememberedRecentlyDeletedForTests();
  });

  it("optimistically removes blueprint from list, drops definition cache, and shows delete toast", async () => {
    const refs: BlueprintReference[] = [
      { externalId: "bp-1", name: "One", lastOpened: 0, createdBy: { email: "u", role: "editor" } },
      { externalId: "bp-2", name: "Two", lastOpened: 0, createdBy: { email: "u", role: "editor" } },
    ];
    queryClient.setQueryData([useListBlueprintsName], refs);
    queryClient.setQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"), {
      definition: { externalId: "bp-1" },
    });

    let resolveDelete: () => void = () => {};
    const archive = vi.fn().mockReturnValue(
      new Promise<void>((r) => {
        resolveDelete = r;
      })
    );
    const { result } = renderHookWithProviders(
      () => ({
        mutation: useDeleteBlueprintMutation(),
        pendingOps: useRecoilValue(pendingBlueprintOpsAtom),
      }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: { archive, delete: vi.fn() } as unknown as IBlueprintService,
        queryClient,
      }
    );

    let mutatePromise: Promise<void> | undefined;
    act(() => {
      mutatePromise = result.current.mutation.mutateAsync("bp-1");
    });

    await waitFor(() => {
      expect(result.current.pendingOps.deleting).toContain("bp-1");
      expect(
        queryClient
          .getQueryData<BlueprintReference[]>([useListBlueprintsName])
          ?.map((b) => b.externalId)
      ).toEqual(["bp-2"]);
    });

    await act(async () => {
      resolveDelete();
      await mutatePromise;
    });

    expect(archive).toHaveBeenCalledWith("bp-1");
    expect(queryClient.getQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"))).toBeUndefined();
    expect(showToast).toHaveBeenCalledWith({
      title: 'Deleted "One"',
      message: "You can restore it from Recently deleted.",
      variant: "delete",
    });
  });
});
