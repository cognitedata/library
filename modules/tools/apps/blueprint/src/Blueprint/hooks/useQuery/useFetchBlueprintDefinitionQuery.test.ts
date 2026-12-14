import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintDefinition, BlueprintReference } from "@/Blueprint/typings";
import { makeRuleGroup } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { QueryClient } from "@tanstack/react-query";
import { waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import useFetchBlueprintDefinition, {
  getFetchBlueprintDefinitionQueryKey,
} from "./useFetchBlueprintDefinitionQuery";

describe("useFetchBlueprintDefinitionQuery", () => {
  const definition: BlueprintDefinition = {
    externalId: "bp-x",
    name: "Real",
    createdBy: { email: "a@b.com", role: "editor" },
    lastOpened: 1,
    nonPDFFiles: [],
    ornateShapes: [],
    timeSeriesTags: [],
    ruleGroups: [],
    ruleBundles: [],
    shapeRuleGroups: {},
  };

  const reference: BlueprintReference = {
    externalId: "bp-x",
    name: "Real",
    lastOpened: 1,
    createdBy: { email: "a@b.com", role: "editor" },
    accessRights: [],
  };

  it("does not fetch when blueprintService missing", () => {
    const { result } = renderHookWithProviders(() => useFetchBlueprintDefinition("bp-x"), {
      mockClient: createMockCogniteClient(),
    });
    expect(result.current.isFetching).toBe(false);
    expect(result.current.data).toBeUndefined();
  });

  it("does not fetch when externalId is empty", () => {
    const load = vi.fn();
    const blueprintService = { load } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useFetchBlueprintDefinition(""), {
      mockClient: createMockCogniteClient(),
      blueprintService,
    });

    expect(result.current.isFetching).toBe(false);
    expect(load).not.toHaveBeenCalled();
  });

  it("returns Untitled fallback when load fails with synthetic 400", async () => {
    const load = vi.fn().mockRejectedValue({ status: 400 });
    const blueprintService = { load } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useFetchBlueprintDefinition("bad-request"), {
      mockClient: createMockCogniteClient(),
      blueprintService,
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data?.definition.name).toBe("Untitled Blueprint");
  });

  it("returns load() result on success", async () => {
    const load = vi.fn().mockResolvedValue({ definition, reference });
    const blueprintService = { load } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useFetchBlueprintDefinition("bp-x"), {
      mockClient: createMockCogniteClient(),
      blueprintService,
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(load).toHaveBeenCalledWith("bp-x");
    expect(result.current.data?.definition.externalId).toBe("bp-x");
    expect(result.current.data?.reference.name).toBe("Real");
  });

  it("gives drawings linked to an asset the rule groups their scope gives them on load", async () => {
    const linkedDefinition: BlueprintDefinition = {
      ...definition,
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "drawn-1",
            type: "RECT",
            name: "drawing",
            userGenerated: true,
            coreAssetExternalId: "pump-1",
          },
          children: [],
        },
      ],
      ruleGroups: [
        makeRuleGroup({ id: "rg-sheet", tags: [] }),
        makeRuleGroup({ id: "rg-pump", tags: ["pump-1"] }),
      ],
      shapeRuleGroups: { "drawn-1": ["rg-manual"] },
    };
    const blueprintService: Partial<IBlueprintService> = {
      load: vi.fn().mockResolvedValue({ definition: linkedDefinition, reference }),
    };

    const { result } = renderHookWithProviders(() => useFetchBlueprintDefinition("bp-x"), {
      mockClient: createMockCogniteClient(),
      blueprintService: blueprintService as IBlueprintService,
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    // A linked shape's groups are derived from scope on load: the untagged group and the asset's
    // tagged one. A stale stored entry does not survive.
    expect(result.current.data?.definition.shapeRuleGroups).toEqual({
      "drawn-1": ["rg-sheet", "rg-pump"],
    });
  });

  it("returns Untitled fallback when load fails with synthetic 404", async () => {
    const load = vi.fn().mockRejectedValue({ status: 404 });
    const blueprintService = { load } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useFetchBlueprintDefinition("missing"), {
      mockClient: createMockCogniteClient(),
      blueprintService,
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data?.definition.name).toBe("Untitled Blueprint");
    expect(result.current.data?.reference.externalId).toBe("missing");
  });

  it("returns Untitled fallback when message indicates missing blueprint", async () => {
    const load = vi.fn().mockRejectedValue(new Error("Instance does not exist"));
    const blueprintService = { load } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useFetchBlueprintDefinition("gone"), {
      mockClient: createMockCogniteClient(),
      blueprintService,
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data?.definition.name).toBe("Untitled Blueprint");
  });

  it("surfaces non-synthetic errors", async () => {
    const load = vi.fn().mockRejectedValue(new Error("network down"));
    const blueprintService = { load } as unknown as IBlueprintService;

    /** Let the hook's `retry` callback apply (wrapper default `retry: false` would block retries). */
    const queryClient = new QueryClient({
      defaultOptions: {
        mutations: { retry: false },
      },
    });

    const { result } = renderHookWithProviders(
      () => useFetchBlueprintDefinition("bp-network-fail"),
      {
        mockClient: createMockCogniteClient(),
        blueprintService,
        queryClient,
      }
    );

    await waitFor(
      () => {
        expect(
          queryClient.getQueryState(getFetchBlueprintDefinitionQueryKey("bp-network-fail"))?.status
        ).toBe("error");
      },
      { timeout: 15_000 }
    );
    expect(result.current.isError).toBe(true);
    expect(String(result.current.error?.message)).toContain("network down");
  });
});
