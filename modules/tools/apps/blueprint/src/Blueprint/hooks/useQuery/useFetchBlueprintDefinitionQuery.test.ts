import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintDefinition, BlueprintReference } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import useFetchBlueprintDefinition from "./useFetchBlueprintDefinitionQuery";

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

  it("does not fetch when blueprintService or externalId is missing", () => {
    const noSvc = renderHookWithProviders(() => useFetchBlueprintDefinition("bp-x"), {
      mockClient: createMockCogniteClient(),
    });
    expect(noSvc.result.current.isFetching).toBe(false);

    const load = vi.fn();
    const emptyId = renderHookWithProviders(() => useFetchBlueprintDefinition(""), {
      mockClient: createMockCogniteClient(),
      blueprintService: { load } as unknown as IBlueprintService,
    });
    expect(emptyId.result.current.isFetching).toBe(false);
    expect(load).not.toHaveBeenCalled();
  });

  it("returns load() result on success and Untitled fallback on 400", async () => {
    const load = vi.fn().mockResolvedValue({ definition, reference });
    const ok = renderHookWithProviders(() => useFetchBlueprintDefinition("bp-x"), {
      mockClient: createMockCogniteClient(),
      blueprintService: { load } as unknown as IBlueprintService,
    });
    await waitFor(() => expect(ok.result.current.isSuccess).toBe(true));
    expect(ok.result.current.data?.definition.externalId).toBe("bp-x");

    const bad = renderHookWithProviders(() => useFetchBlueprintDefinition("bad"), {
      mockClient: createMockCogniteClient(),
      blueprintService: {
        load: vi.fn().mockRejectedValue({ status: 400 }),
      } as unknown as IBlueprintService,
    });
    await waitFor(() => expect(bad.result.current.isSuccess).toBe(true));
    expect(bad.result.current.data?.definition.name).toBe("Untitled Blueprint");
  });
});
