import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { ruleLibraryKeys, useRuleLibraryQueries } from "./useRuleLibraryQueries";

describe("useRuleLibraryQueries", () => {
  it("generates stable query keys", () => {
    expect(ruleLibraryKeys.groupStubs()).toEqual(["rule-library", "groups", "all"]);
    expect(ruleLibraryKeys.groupFull("g1")).toEqual(["rule-library", "groups", "full", "g1"]);
    expect(ruleLibraryKeys.bundleStubs()).toEqual(["rule-library", "bundles", "all"]);
    expect(ruleLibraryKeys.bundleMembers("b1")).toEqual([
      "rule-library",
      "bundles",
      "members",
      "b1",
    ]);
  });

  it("loads group and bundle stubs when blueprintService is available", async () => {
    const mockBlueprintService = {
      listGlobalImportableRuleGroups: vi.fn().mockResolvedValue([{ id: "g1" }]),
      listGlobalImportableRuleBundlesWithGroupIds: vi.fn().mockResolvedValue([{ id: "b1" }]),
    };

    const { result } = renderHookWithProviders(() => useRuleLibraryQueries(), {
      blueprintService: mockBlueprintService as never,
    });

    await waitFor(() => {
      expect(result.current.groupsLoading).toBe(false);
      expect(result.current.bundlesLoading).toBe(false);
    });

    expect(result.current.groupStubs).toEqual([{ id: "g1" }]);
    expect(result.current.bundleStubs).toEqual([{ id: "b1" }]);
  });

  it("surfaces query errors from blueprint service failures", async () => {
    const mockBlueprintService = {
      listGlobalImportableRuleGroups: vi.fn().mockRejectedValue(new Error("DMS down")),
      listGlobalImportableRuleBundlesWithGroupIds: vi
        .fn()
        .mockRejectedValue(new Error("bundle down")),
    };

    const { result } = renderHookWithProviders(() => useRuleLibraryQueries(), {
      blueprintService: mockBlueprintService as never,
    });

    await waitFor(() => {
      expect(result.current.groupsError).toBeTruthy();
      expect(result.current.bundlesError).toBeTruthy();
    });
  });
});
