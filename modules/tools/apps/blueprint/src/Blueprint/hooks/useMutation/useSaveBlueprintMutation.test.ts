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
import useSaveBlueprintMutation from "./useSaveBlueprintMutation";

describe("useSaveBlueprintMutation", () => {
  let queryClient: QueryClient;

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
    vi.spyOn(toast, "error").mockImplementation(() => undefined);
  });

  it("saves blueprint and updates cache", async () => {
    const definition = makeBlueprintDefinition({ externalId: "bp-1", name: "Saved" });
    const save = vi.fn().mockResolvedValue({ externalId: "bp-1" } as BlueprintReference);
    const blueprintService = { save } as unknown as IBlueprintService;

    queryClient.setQueryData(
      [useListBlueprintsName],
      [
        {
          externalId: "bp-1",
          name: "Old",
          lastOpened: 0,
          createdBy: definition.createdBy,
        },
      ]
    );

    const onSuccess = vi.fn();
    const { result } = renderHookWithProviders(() => useSaveBlueprintMutation({ onSuccess }), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });

    await act(async () => {
      await result.current.mutateAsync(definition);
    });

    expect(save).toHaveBeenCalledWith(definition);
    expect(onSuccess).toHaveBeenCalledWith(
      definition,
      expect.objectContaining({ externalId: definition.externalId })
    );
    const list = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    expect(list?.[0].name).toBe("Saved");
    const cached = queryClient.getQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"));
    expect(cached).toBeTruthy();
  });

  it("shouldUpdateCache false skips the cache write but still calls onSuccess", async () => {
    const definition = makeBlueprintDefinition({ externalId: "bp-1", name: "Saved" });
    const save = vi.fn().mockResolvedValue({ externalId: "bp-1" } as BlueprintReference);
    const blueprintService = { save } as unknown as IBlueprintService;
    const onSuccess = vi.fn();
    const { result } = renderHookWithProviders(
      () => useSaveBlueprintMutation({ onSuccess, shouldUpdateCache: () => false }),
      { mockClient: createMockCogniteClient(), blueprintService, queryClient }
    );
    await act(async () => {
      await result.current.mutateAsync(definition);
    });
    expect(onSuccess).toHaveBeenCalled();
    expect(queryClient.getQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"))).toBeUndefined();
  });

  it("invokes onError callback for save failures", async () => {
    const save = vi.fn().mockRejectedValue(new Error("save failed"));
    const blueprintService = { save } as unknown as IBlueprintService;
    const onError = vi.fn();

    const { result } = renderHookWithProviders(() => useSaveBlueprintMutation({ onError }), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });

    await act(async () => {
      try {
        await result.current.mutateAsync(makeBlueprintDefinition());
      } catch {
        // expected
      }
    });

    expect(onError).toHaveBeenCalled();
    expect(toast.error).toHaveBeenCalled();
  });

  it("reports a skipped save to onError only when reportSkipped is set", async () => {
    vi.mocked(toast.error).mockClear();
    const { BlueprintSaveSkippedError } = await import("@/Blueprint/service/cdf-error-utils");
    const save = vi.fn().mockRejectedValue(new BlueprintSaveSkippedError("refused"));
    const blueprintService = { save } as unknown as IBlueprintService;
    const quiet = vi.fn();
    const loud = vi.fn();
    const a = renderHookWithProviders(() => useSaveBlueprintMutation({ onError: quiet }), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });
    const b = renderHookWithProviders(
      () => useSaveBlueprintMutation({ onError: loud, reportSkipped: true }),
      { mockClient: createMockCogniteClient(), blueprintService, queryClient }
    );
    const def = makeBlueprintDefinition();
    await act(async () => {
      await a.result.current.mutateAsync(def).catch(() => undefined);
      await b.result.current.mutateAsync(def).catch(() => undefined);
    });
    expect(quiet).not.toHaveBeenCalled();
    expect(loud).toHaveBeenCalledWith(expect.any(Error), def);
    expect(toast.error).not.toHaveBeenCalled();
  });
});
