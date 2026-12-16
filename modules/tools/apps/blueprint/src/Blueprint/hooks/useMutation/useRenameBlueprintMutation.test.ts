import { getFetchBlueprintDefinitionQueryKey } from "@/Blueprint/hooks/useQuery/blueprintQueryKeys";
import { useListBlueprintsName } from "@/Blueprint/hooks/useQuery/blueprintQueryKeys";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintReference } from "@/Blueprint/typings";
import { createMockCogniteClient, makeBlueprintDefinition } from "@/test-utils";
import { renderHookWithProviders } from "@/test-utils";
import { QueryClient } from "@tanstack/react-query";
import { act } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { useRenameBlueprintMutation } from "./useRenameBlueprintMutation";

describe("useRenameBlueprintMutation", () => {
  let queryClient: QueryClient;
  const ref: BlueprintReference = {
    externalId: "bp-1",
    name: "Old name",
    lastOpened: 0,
    createdBy: { email: "u@test.com", role: "editor" },
  };

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
    vi.spyOn(queryClient, "invalidateQueries").mockResolvedValue(undefined as never);
    queryClient.setQueryData([useListBlueprintsName], [ref]);
    queryClient.setQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"), {
      definition: makeBlueprintDefinition({ externalId: "bp-1", name: "Old name" }),
      reference: ref,
    });
  });

  it("renames through the service and patches the list and definition caches", async () => {
    const renameBlueprint = vi.fn().mockResolvedValue(undefined);
    const blueprintService = { renameBlueprint } as unknown as IBlueprintService;
    const { result } = renderHookWithProviders(() => useRenameBlueprintMutation(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });

    const before = Date.now();
    await act(async () => {
      await result.current.mutateAsync({ externalId: "bp-1", name: "New name" });
    });

    expect(renameBlueprint).toHaveBeenCalledWith("bp-1", "New name");
    const list = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    expect(list?.[0].name).toBe("New name");
    // A rename is an edit: it becomes the blueprint's "Last edited" time.
    expect(list?.[0].lastOpened).toBeGreaterThanOrEqual(before);
    const cached = queryClient.getQueryData<{
      definition: { name: string; lastOpened: number };
      reference: { name: string; lastOpened: number };
    }>(getFetchBlueprintDefinitionQueryKey("bp-1"));
    expect(cached?.definition.name).toBe("New name");
    expect(cached?.reference.name).toBe("New name");
    expect(cached?.definition.lastOpened).toBe(list?.[0].lastOpened);
    expect(cached?.reference.lastOpened).toBe(list?.[0].lastOpened);
  });

  it("puts the old name back when the rename fails", async () => {
    const blueprintService = {
      renameBlueprint: vi.fn().mockRejectedValue(new Error("fail")),
    } as unknown as IBlueprintService;
    const { result } = renderHookWithProviders(() => useRenameBlueprintMutation(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });

    await act(async () => {
      await result.current.mutateAsync({ externalId: "bp-1", name: "New name" }).catch(() => {});
    });

    const list = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    expect(list?.[0].name).toBe("Old name");
    expect(list?.[0].lastOpened).toBe(0);
  });
});
