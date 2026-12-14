import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { ruleLibraryKeys, useRuleLibraryQueries } from "./useRuleLibraryQueries";

describe("ruleLibraryKeys", () => {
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
});

describe("useRuleLibraryQueries", () => {
  it("returns empty arrays and loading state when blueprintService is unavailable", () => {
    const { result } = renderHookWithProviders(() => useRuleLibraryQueries(), {
      blueprintService: undefined,
    });
    expect(result.current.groupStubs).toEqual([]);
    expect(result.current.bundleStubs).toEqual([]);
    expect(result.current.groupsError).toBeNull();
  });

  it("reports loading while group and bundle queries are pending", () => {
    const { result } = renderHookWithProviders(() => useRuleLibraryQueries(), {
      blueprintService: {
        listGlobalImportableRuleGroups: vi.fn(() => new Promise(() => {})),
        listGlobalImportableRuleBundles: vi.fn(() => new Promise(() => {})),
      } as never,
    });

    expect(result.current.groupsLoading).toBe(true);
    expect(result.current.bundlesLoading).toBe(true);
  });

  it("loads group stubs and bundle stubs when blueprintService is available", async () => {
    const mockBlueprintService = {
      listGlobalImportableRuleGroups: vi.fn().mockResolvedValue([{ id: "g1" }]),
      listGlobalImportableRuleBundles: vi.fn().mockResolvedValue([{ id: "b1" }]),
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
      listGlobalImportableRuleBundles: vi.fn().mockResolvedValue([]),
    };

    const { result } = renderHookWithProviders(() => useRuleLibraryQueries(), {
      blueprintService: mockBlueprintService as never,
    });

    await waitFor(() => {
      expect(result.current.groupsError).toBeTruthy();
    });
    expect(result.current.groupsLoading).toBe(false);
  });

  it("surfaces bundle query errors from blueprint service failures", async () => {
    const mockBlueprintService = {
      listGlobalImportableRuleGroups: vi.fn().mockResolvedValue([]),
      listGlobalImportableRuleBundles: vi.fn().mockRejectedValue(new Error("bundle down")),
    };

    const { result } = renderHookWithProviders(() => useRuleLibraryQueries(), {
      blueprintService: mockBlueprintService as never,
    });

    await waitFor(() => {
      expect(result.current.bundlesError).toBeTruthy();
    });
    expect(result.current.bundlesLoading).toBe(false);
  });
});
