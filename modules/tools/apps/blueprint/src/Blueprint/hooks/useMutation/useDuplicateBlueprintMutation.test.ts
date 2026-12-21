import {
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
import { useDuplicateBlueprintMutation } from "./useDuplicateBlueprintMutation";

const { showToast, hideToast } = vi.hoisted(() => ({ showToast: vi.fn(), hideToast: vi.fn() }));
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast, hideToast }),
}));
vi.mock("@/contexts/NavigationContext", () => ({
  useNavigation: () => ({ navigate: vi.fn(), currentPage: "home" as const }),
}));

describe("useDuplicateBlueprintMutation", () => {
  const currentUser: User = { email: "author@test.com", role: "editor", uid: "author-1" };
  let queryClient: QueryClient;

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
    showToast.mockReset();
    clearRememberedCreatedBlueprintsForTests();
  });

  it("inserts placeholder, tracks pending duplicating, and replaces with returned ref", async () => {
    queryClient.setQueryData(
      [useListBlueprintsName],
      [{ externalId: "source-1", name: "Alpha", lastOpened: 100, createdBy: currentUser }]
    );
    let resolveDup: (ref: BlueprintReference) => void = () => {};
    const duplicate = vi.fn().mockReturnValue(
      new Promise<BlueprintReference>((r) => {
        resolveDup = r;
      })
    );

    const { result } = renderHookWithProviders(
      () => ({
        mutation: useDuplicateBlueprintMutation(),
        pendingOps: useRecoilValue(pendingBlueprintOpsAtom),
      }),
      {
        mockClient: createMockCogniteClient(),
        user: currentUser,
        blueprintService: { duplicate } as unknown as IBlueprintService,
        queryClient,
      }
    );

    let pending: Promise<BlueprintReference> | undefined;
    act(() => {
      pending = result.current.mutation.mutateAsync({
        sourceExternalId: "source-1",
        copyExternalId: "copy-1",
        name: "Copy of Alpha",
        visibility: "PRIVATE",
        accessRights: [],
      });
    });

    await waitFor(() => expect(result.current.pendingOps.duplicating).toContain("copy-1"));
    await act(async () => {
      resolveDup({
        externalId: "copy-1",
        name: "Copy of Alpha",
        lastOpened: 200,
        createdBy: currentUser,
      });
      await pending;
    });
    expect(result.current.pendingOps.duplicating).not.toContain("copy-1");
    expect(duplicate).toHaveBeenCalledTimes(1);
  });
});
