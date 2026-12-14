import { useListBlueprintsName } from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintReference } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils";
import { renderHookWithProviders } from "@/test-utils";
import { toast } from "@cognite/cogs.js";
import { QueryClient } from "@tanstack/react-query";
import { act, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import useCreateBlueprintMutation from "./useCreateBlueprintMutation";

describe("useCreateBlueprintMutation", () => {
  let queryClient: QueryClient;

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
    vi.spyOn(toast, "error").mockImplementation(() => undefined);
  });

  it("creates blueprint and optimistically appends to list cache", async () => {
    const existing: BlueprintReference[] = [
      {
        externalId: "bp-old",
        name: "Old",
        lastOpened: 0,
        createdBy: { email: "u@test.com", role: "editor" },
      },
    ];
    queryClient.setQueryData([useListBlueprintsName], existing);

    const newRef: BlueprintReference = {
      externalId: "bp-new",
      name: "New",
      lastOpened: 1,
      createdBy: { email: "u@test.com", role: "editor" },
    };
    const save = vi.fn().mockResolvedValue(newRef);
    const blueprintService = { save } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useCreateBlueprintMutation(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });

    await act(async () => {
      await result.current.mutateAsync();
    });

    const list = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    expect(list).toEqual([...existing, newRef]);
  });

  it("shows toast on error", async () => {
    const blueprintService = {
      save: vi.fn().mockRejectedValue(new Error("denied")),
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useCreateBlueprintMutation(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      queryClient,
    });

    await act(async () => {
      try {
        await result.current.mutateAsync();
      } catch {
        // expected
      }
    });

    await waitFor(() => expect(toast.error).toHaveBeenCalled());
  });
});
