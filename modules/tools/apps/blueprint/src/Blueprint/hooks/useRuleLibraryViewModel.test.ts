import { useRuleLibraryViewModel } from "@/Blueprint/hooks/useRuleLibraryViewModel";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { act, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

const { showToast } = vi.hoisted(() => ({ showToast: vi.fn() }));
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast, hideToast: vi.fn() }),
}));

const { stableConfig, stableAc } = vi.hoisted(() => ({
  stableConfig: {
    Asset: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
    "Time Series": { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
    File: { space: "cdf_cdm", externalId: "CogniteFile", version: "v1" },
  },
  stableAc: { superuserGroupIds: [] as string[], editorGroupIds: [] as string[] },
}));

vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({
    config: stableConfig,
    accessControl: stableAc,
    application: {},
    isLoading: false,
    canEdit: true,
    setConfig: vi.fn(),
    setAccessControl: vi.fn(),
  }),
}));

describe("useRuleLibraryViewModel", () => {
  beforeEach(() => vi.clearAllMocks());

  it("loads global rule groups and bundles and filters by search query", async () => {
    const blueprintService = {
      listGlobalImportableRuleGroups: vi.fn().mockResolvedValue([
        { id: "g1", name: "Alpha Rules" },
        { id: "g2", name: "Beta Rules" },
      ]),
      listGlobalImportableRuleBundlesWithGroupIds: vi
        .fn()
        .mockResolvedValue([{ id: "b1", name: "Bundle A" }]),
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: { current: null },
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService,
        user: { email: "admin@test.com", role: "superuser" },
      }
    );

    await waitFor(() => expect(result.current.groups).toHaveLength(2));
    expect(result.current.bundles).toHaveLength(1);

    act(() => result.current.setSearch("alpha"));
    expect(result.current.filteredGroups.map((g) => g.id)).toEqual(["g1"]);
  });
});
