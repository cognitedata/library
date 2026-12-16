import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintReference } from "@/Blueprint/typings";
import { createMockCogniteClient, renderHookWithProviders } from "@/test-utils";
import { QueryClient } from "@tanstack/react-query";
import { waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  clearRememberedRecentlyDeletedForTests,
  forgetLeftRecentlyDeleted,
  putBackInRecentlyDeletedList,
  rememberLeftRecentlyDeleted,
  rememberRecentlyDeletedBlueprint,
  removeFromRecentlyDeletedList,
  useListDeletedBlueprints,
  useListDeletedBlueprintsName,
} from "./useListDeletedBlueprintsQuery";

const ref = (externalId: string): BlueprintReference => ({
  externalId,
  name: externalId,
  lastOpened: 0,
  createdBy: { email: "u@test.com", role: "editor" },
  isArchived: true,
});

function render(listRecentlyDeleted: () => Promise<BlueprintReference[]>, enabled = true) {
  const blueprintService = {
    listRecentlyDeleted: vi.fn(listRecentlyDeleted),
  } as unknown as IBlueprintService;
  const view = renderHookWithProviders(() => useListDeletedBlueprints(enabled), {
    mockClient: createMockCogniteClient(),
    blueprintService,
  });
  return { ...view, blueprintService };
}

describe("useListDeletedBlueprints", () => {
  beforeEach(() => {
    clearRememberedRecentlyDeletedForTests();
  });

  it("does not fetch until the Recently deleted filter is shown", () => {
    const { blueprintService } = render(async () => [ref("bp-1")], false);
    expect(blueprintService.listRecentlyDeleted).not.toHaveBeenCalled();
  });

  it("lists Recently deleted", async () => {
    const { result } = render(async () => [ref("bp-1")]);
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data?.map((bp) => bp.externalId)).toEqual(["bp-1"]);
  });

  it("keeps lagging fetches in line with what this session deleted, restored or purged", async () => {
    rememberRecentlyDeletedBlueprint(ref("bp-just-deleted"));
    rememberLeftRecentlyDeleted("bp-restored");
    rememberLeftRecentlyDeleted("bp-failed-restore", { pending: true });
    forgetLeftRecentlyDeleted("bp-failed-restore");

    const { result } = render(async () => [
      ref("bp-restored"),
      ref("bp-failed-restore"),
      ref("bp-old"),
    ]);
    await waitFor(() => expect(result.current.isSuccess).toBe(true));

    expect(result.current.data?.map((bp) => bp.externalId)).toEqual([
      "bp-just-deleted",
      "bp-failed-restore",
      "bp-old",
    ]);
  });
});

describe("Recently deleted list cache edits", () => {
  it("takes a row out and puts only that row back", async () => {
    const queryClient = new QueryClient();
    queryClient.setQueryData([useListDeletedBlueprintsName], [ref("a"), ref("b"), ref("c")]);

    const context = await removeFromRecentlyDeletedList(queryClient, "b");
    expect(context).toEqual({ removed: { ref: ref("b"), index: 1 }, name: "b" });
    queryClient.setQueryData<BlueprintReference[]>([useListDeletedBlueprintsName], (prev) =>
      prev?.filter((bp) => bp.externalId !== "c")
    );

    putBackInRecentlyDeletedList(queryClient, "b", context);
    expect(
      queryClient
        .getQueryData<BlueprintReference[]>([useListDeletedBlueprintsName])
        ?.map((bp) => bp.externalId)
    ).toEqual(["a", "b"]);
  });

  it("refetches when there was no cached row to put back", async () => {
    const queryClient = new QueryClient();
    const invalidate = vi.spyOn(queryClient, "invalidateQueries");

    const context = await removeFromRecentlyDeletedList(queryClient, "x");
    putBackInRecentlyDeletedList(queryClient, "x", context);

    expect(context.removed).toBeUndefined();
    expect(invalidate).toHaveBeenCalledWith({ queryKey: [useListDeletedBlueprintsName] });
  });
});
