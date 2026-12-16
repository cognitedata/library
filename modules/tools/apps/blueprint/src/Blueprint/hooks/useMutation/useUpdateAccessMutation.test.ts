import { getFetchBlueprintDefinitionQueryKey } from "@/Blueprint/hooks/useQuery/blueprintQueryKeys";
import { useListBlueprintsName } from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintReference } from "@/Blueprint/typings";
import { createMockCogniteClient, makeBlueprintDefinition } from "@/test-utils";
import { renderHookWithProviders } from "@/test-utils";
import { toast } from "@cognite/cogs.js";
import { QueryClient } from "@tanstack/react-query";
import { act } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { useUpdateAccessMutation } from "./useUpdateAccessMutation";

describe("useUpdateAccessMutation", () => {
  let queryClient: QueryClient;

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
    vi.spyOn(toast, "error").mockImplementation(() => undefined);
    vi.spyOn(queryClient, "refetchQueries").mockResolvedValue(undefined as never);
  });

  it("updates access and patches caches", async () => {
    const ref: BlueprintReference = {
      externalId: "bp-1",
      name: "BP",
      lastOpened: 0,
      createdBy: { email: "u@test.com", role: "editor" },
    };
    queryClient.setQueryData([useListBlueprintsName], [ref]);
    const definition = makeBlueprintDefinition({ externalId: "bp-1" });
    queryClient.setQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"), {
      definition,
      reference: ref,
    });

    const updateAccess = vi.fn().mockResolvedValue(undefined);
    const blueprintService = { updateAccess } as unknown as IBlueprintService;

    const onSuccess = vi.fn();
    const { result } = renderHookWithProviders(() => useUpdateAccessMutation({ onSuccess }), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });

    await act(async () => {
      await result.current.mutateAsync({
        externalId: "bp-1",
        accessType: "PUBLIC",
        accessRights: [{ email: "viewer@test.com", access: "READ" }],
      });
    });

    expect(updateAccess).toHaveBeenCalledWith(
      "bp-1",
      [{ email: "viewer@test.com", access: "READ" }],
      "PUBLIC"
    );
    expect(onSuccess).toHaveBeenCalled();
    const list = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    expect(list?.[0].accessType).toBe("PUBLIC");
  });

  it("shows toast on error", async () => {
    const blueprintService = {
      updateAccess: vi.fn().mockRejectedValue(new Error("fail")),
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useUpdateAccessMutation(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });

    await act(async () => {
      try {
        await result.current.mutateAsync({ externalId: "bp-1" });
      } catch {
        // expected
      }
    });

    expect(toast.error).toHaveBeenCalled();
  });
});
