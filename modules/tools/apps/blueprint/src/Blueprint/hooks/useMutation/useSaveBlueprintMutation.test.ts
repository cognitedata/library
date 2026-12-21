import { getFetchBlueprintDefinitionQueryKey } from "@/Blueprint/hooks/useQuery/blueprintQueryKeys";
import { useListBlueprintsName } from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintReference } from "@/Blueprint/typings";
import {
  createMockCogniteClient,
  makeBlueprintDefinition,
  renderHookWithProviders,
} from "@/test-utils";
import { toast } from "@cognite/cogs.js";
import { QueryClient } from "@tanstack/react-query";
import { act } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import useSaveBlueprintMutation from "./useSaveBlueprintMutation";

describe("useSaveBlueprintMutation", () => {
  let queryClient: QueryClient;

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
    vi.spyOn(toast, "error").mockImplementation(() => undefined);
  });

  it("saves blueprint, updates cache, and invokes onSuccess", async () => {
    const definition = makeBlueprintDefinition({ externalId: "bp-1", name: "Saved" });
    const save = vi.fn().mockResolvedValue({ externalId: "bp-1" } as BlueprintReference);
    queryClient.setQueryData(
      [useListBlueprintsName],
      [{ externalId: "bp-1", name: "Old", lastOpened: 0, createdBy: definition.createdBy }]
    );
    const onSuccess = vi.fn();
    const { result } = renderHookWithProviders(() => useSaveBlueprintMutation({ onSuccess }), {
      mockClient: createMockCogniteClient(),
      blueprintService: { save } as unknown as IBlueprintService,
      queryClient,
    });

    await act(async () => {
      await result.current.mutateAsync(definition);
    });
    expect(save).toHaveBeenCalledWith(definition);
    expect(onSuccess).toHaveBeenCalled();
    expect(queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName])?.[0].name).toBe(
      "Saved"
    );
    expect(queryClient.getQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"))).toBeTruthy();
  });

  it("reports errors and respects reportSkipped for BlueprintSaveSkippedError", async () => {
    const { BlueprintSaveSkippedError } = await import("@/Blueprint/service/cdf-error-utils");
    const onError = vi.fn();
    const { result } = renderHookWithProviders(
      () => useSaveBlueprintMutation({ onError, reportSkipped: true }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: {
          save: vi.fn().mockRejectedValue(new BlueprintSaveSkippedError("refused")),
        } as unknown as IBlueprintService,
        queryClient,
      }
    );
    await act(async () => {
      await result.current.mutateAsync(makeBlueprintDefinition()).catch(() => undefined);
    });
    expect(onError).toHaveBeenCalled();
    expect(toast.error).not.toHaveBeenCalled();
  });
});
