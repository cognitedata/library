import { getBlueprintArchivedStateQueryKey } from "@/Blueprint/hooks/useQuery/useBlueprintArchivedStateQuery";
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
import { act } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { useRestoreBlueprintMutation } from "./useRestoreBlueprintMutation";

const { showToast } = vi.hoisted(() => ({ showToast: vi.fn() }));
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast, hideToast: vi.fn() }),
}));

const deletedRef: BlueprintReference = {
  externalId: "bp-1",
  name: "One",
  lastOpened: 5,
  createdBy: { email: "u@test.com", role: "editor" },
  isArchived: true,
};

describe("useRestoreBlueprintMutation", () => {
  let queryClient: QueryClient;

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
    showToast.mockReset();
    clearRememberedCreatedBlueprintsForTests();
    clearRememberedRecentlyDeletedForTests();
  });

  it("moves the row back to blueprints and invalidates archived state", async () => {
    queryClient.setQueryData([useListDeletedBlueprintsName], [deletedRef]);
    queryClient.setQueryData([useListBlueprintsName], []);
    queryClient.setQueryData(getBlueprintArchivedStateQueryKey("bp-1"), {
      archived: true,
      blueprint: deletedRef,
    });
    const restore = vi.fn().mockResolvedValue(undefined);
    const { result } = renderHookWithProviders(() => useRestoreBlueprintMutation(), {
      mockClient: createMockCogniteClient(),
      blueprintService: { restore } as unknown as IBlueprintService,
      queryClient,
    });
    await act(async () => {
      await result.current.mutateAsync(deletedRef);
    });
    expect(restore).toHaveBeenCalledWith("bp-1");
    expect(
      queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName])?.[0]?.externalId
    ).toBe("bp-1");
    expect(
      queryClient.getQueryState(getBlueprintArchivedStateQueryKey("bp-1"))?.isInvalidated
    ).toBe(true);
  });
});
