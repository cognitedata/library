import { useRuleLibraryViewModel } from "@/Blueprint/hooks/useRuleLibraryViewModel";
import type { IBlueprintDMSServiceStatic } from "@/Blueprint/service/IBlueprintDMSService";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { RuleGroup } from "@/Blueprint/typings";
import { ruleLibraryKeys } from "@/pages/useRuleLibraryQueries";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import type { CogniteClient } from "@cognite/sdk";
import { QueryClient } from "@tanstack/react-query";
import { act, waitFor } from "@testing-library/react";
import type { RefObject } from "react";
import type React from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const { showToast } = vi.hoisted(() => ({ showToast: vi.fn() }));

// Consumed via direct hook import; stubbed to capture toast notifications without provider tree.
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast, hideToast: vi.fn() }),
}));

const { stableConfig, stableAc, mockSetConfig, mockSetAccessControl } = vi.hoisted(() => ({
  stableConfig: {
    Asset: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
    "Time Series": { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
    File: { space: "cdf_cdm", externalId: "CogniteFile", version: "v1" },
  },
  stableAc: { superuserGroupIds: [] as string[], editorGroupIds: [] as string[] },
  mockSetConfig: vi.fn(),
  mockSetAccessControl: vi.fn(),
}));

// Consumed via direct hook import; stubbed to provide stable app configuration and setter spies.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({
    config: stableConfig,
    accessControl: stableAc,
    application: {},
    isLoading: false,
    canEdit: true,
    setConfig: mockSetConfig,
    setAccessControl: mockSetAccessControl,
  }),
}));

// Spreadsheet parser is a static import; stubbed to supply mock sheet data without xlsx files.
vi.mock("@/Blueprint/utils/parseRulesSpreadsheet", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/utils/parseRulesSpreadsheet")>();
  return {
    ...actual,
    listRulesSpreadsheetSheetNames: vi.fn().mockResolvedValue(["Sheet1", "Sheet2"]),
    validateRulesSpreadsheetSheet: vi.fn().mockResolvedValue({ ok: true, warnings: [] }),
    parseRulesSpreadsheet: vi.fn().mockResolvedValue({
      rows: [],
      byCogniteTimeSeriesInstance: new Map(),
      byAsset: new Map(),
      warnings: [],
      schema: "legacy-schema",
    }),
  };
});

import {
  type ParsedRulesSpreadsheet,
  listRulesSpreadsheetSheetNames,
  parseRulesSpreadsheet,
  validateRulesSpreadsheetSheet,
} from "@/Blueprint/utils/parseRulesSpreadsheet";

function createDmsMock() {
  return {
    saveGlobalRuleGroup: vi.fn().mockResolvedValue(undefined),
    deleteGlobalRuleGroup: vi.fn().mockResolvedValue(undefined),
    saveGlobalRuleBundle: vi.fn().mockResolvedValue(undefined),
    deleteGlobalRuleBundle: vi.fn().mockResolvedValue(undefined),
    fetchGlobalRuleGroupFull: vi.fn().mockResolvedValue(null),
    fetchBundleMemberGroupIds: vi.fn().mockResolvedValue([]),
  };
}

function blueprintStub(
  groups: Array<{ id: string; name: string }> = [
    { id: "g1", name: "Alpha Rules" },
    { id: "g2", name: "Beta Rules" },
  ],
  bundles: Array<{ id: string; name: string }> = [{ id: "b1", name: "Bundle A" }]
): IBlueprintService {
  return {
    listGlobalImportableRuleGroups: vi.fn().mockResolvedValue(groups),
    listGlobalImportableRuleBundles: vi.fn().mockResolvedValue(bundles),
  } as unknown as IBlueprintService;
}

describe("useRuleLibraryViewModel", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  const noopRef: RefObject<HTMLInputElement | null> = { current: null };

  function setup(options?: {
    queryClient?: QueryClient;
    mockClient?: CogniteClient;
    blueprintService?: IBlueprintService;
  }) {
    const mockDms = createDmsMock();
    const qc =
      options?.queryClient ??
      new QueryClient({
        defaultOptions: {
          queries: { retry: false },
          mutations: { retry: false },
        },
      });
    const hook = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: options?.mockClient ?? createMockCogniteClient(),
        blueprintService: options?.blueprintService ?? blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
        queryClient: qc,
      }
    );
    return { ...hook, mockDms, queryClient: qc };
  }

  it("lists library groups and bundles by name, then id, whatever order the server returns", async () => {
    const { result } = setup({
      blueprintService: blueprintStub(
        [
          { id: "g3", name: "beta" },
          { id: "g2", name: "Beta" },
          { id: "g1", name: "Alpha" },
        ],
        [
          { id: "b2", name: "Same" },
          { id: "b1", name: "Same" },
        ]
      ),
    });
    await waitFor(() => expect(result.current.groups.length).toBe(3));
    expect(result.current.groups.map((g) => g.id)).toEqual(["g1", "g2", "g3"]);
    expect(result.current.bundles.map((b) => b.id)).toEqual(["b1", "b2"]);
  });

  it("filteredGroups narrows when setSearch is used", async () => {
    const { result } = setup();
    await waitFor(() => {
      expect(result.current.groups.length).toBe(2);
    });
    act(() => {
      result.current.setSearch("beta");
    });
    expect(result.current.filteredGroups).toHaveLength(1);
    expect(result.current.filteredGroups[0]!.name).toMatch(/beta/i);
  });

  it("handleSaveGlobal calls dmsService.saveGlobalRuleGroup and invalidates only the rule-library lists", async () => {
    const { result, mockDms, queryClient } = setup();
    const spy = vi.spyOn(queryClient, "invalidateQueries");
    const setDataSpy = vi.spyOn(queryClient, "setQueryData");
    await waitFor(() => {
      expect(result.current.groups.length).toBe(2);
    });
    const group: RuleGroup = { id: "g1", name: "G", rules: [], isGlobal: true };
    await act(async () => {
      await result.current.handleSaveGlobal(group);
    });
    expect(mockDms.saveGlobalRuleGroup).toHaveBeenCalled();
    expect(setDataSpy).toHaveBeenCalled();
    expect(spy).toHaveBeenCalledWith({
      queryKey: ["rule-library", "groups", "all"],
      exact: true,
    });
    // Only the lists: invalidating the whole prefix would drop every cached group's details.
    expect(spy).not.toHaveBeenCalledWith({ queryKey: ["rule-library"] });
  });

  it("handleSaveGlobal passes tags through to saveGlobalRuleGroup", async () => {
    const { result, mockDms } = setup();
    await waitFor(() => {
      expect(result.current.groups.length).toBe(2);
    });
    const group: RuleGroup = {
      id: "g1",
      name: "G",
      rules: [],
      isGlobal: true,
      tags: ["ts-a", "ts-b"],
    };
    await act(async () => {
      await result.current.handleSaveGlobal(group);
    });
    expect(mockDms.saveGlobalRuleGroup).toHaveBeenCalledWith(
      expect.anything(),
      expect.objectContaining({ tags: ["ts-a", "ts-b"], isGlobal: true })
    );
  });

  it("handleDelete calls dmsService.deleteGlobalRuleGroup", async () => {
    const { result, mockDms, queryClient } = setup();
    const spy = vi.spyOn(queryClient, "invalidateQueries");
    await act(async () => {
      await result.current.handleDelete("g1");
    });
    expect(mockDms.deleteGlobalRuleGroup).toHaveBeenCalled();
    expect(spy).toHaveBeenCalledWith({
      queryKey: ["rule-library", "groups", "all"],
      exact: true,
    });
    // Only the lists: invalidating the whole prefix would drop every cached group's details.
    expect(spy).not.toHaveBeenCalledWith({ queryKey: ["rule-library"] });
  });

  it("handleSaveBundle and handleDeleteBundle call dms and invalidate", async () => {
    const { result, mockDms, queryClient } = setup();
    const spy = vi.spyOn(queryClient, "invalidateQueries");
    await act(async () => {
      await result.current.handleSaveBundle({
        id: "b1",
        name: "B",
        ruleGroupIds: [],
        isGlobal: true,
        bulkApply: true,
      });
    });
    expect(mockDms.saveGlobalRuleBundle).toHaveBeenCalled();
    expect(spy).toHaveBeenCalledWith({
      queryKey: ["rule-library", "groups", "all"],
      exact: true,
    });
    // Only the lists: invalidating the whole prefix would drop every cached group's details.
    expect(spy).not.toHaveBeenCalledWith({ queryKey: ["rule-library"] });
    spy.mockClear();
    await act(async () => {
      await result.current.handleDeleteBundle("b1");
    });
    expect(mockDms.deleteGlobalRuleBundle).toHaveBeenCalled();
    expect(spy).toHaveBeenCalledWith({
      queryKey: ["rule-library", "groups", "all"],
      exact: true,
    });
    // Only the lists: invalidating the whole prefix would drop every cached group's details.
    expect(spy).not.toHaveBeenCalledWith({ queryKey: ["rule-library"] });
  });

  it("handleCancelSpreadsheetImport aborts in-flight timeseries load and clears loading state", async () => {
    let resolveList: (value: { items: []; nextCursor?: string }) => void = () => {};
    const listPromise = new Promise<{ items: []; nextCursor?: string }>((resolve) => {
      resolveList = resolve;
    });
    const mockClient = createMockCogniteClient();
    vi.mocked(mockClient.instances.list).mockReturnValue(listPromise as never);

    const { result } = setup({ mockClient: mockClient as never });
    await waitFor(() => {
      expect(result.current.groups.length).toBe(2);
    });

    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });

    await act(async () => {
      await result.current.handleSpreadsheetImport({
        target: { files: [file], value: "rules.xlsx" },
      } as unknown as React.ChangeEvent<HTMLInputElement>);
    });

    expect(result.current.importSheetDialog).not.toBeNull();

    let continuePromise: Promise<void> | undefined;
    act(() => {
      continuePromise = result.current.handleImportSheetDialogContinue();
    });
    await waitFor(() => {
      expect(result.current.importLoading).toBe(true);
    });

    act(() => {
      result.current.handleCancelSpreadsheetImport();
    });

    expect(result.current.importLoading).toBe(false);
    expect(result.current.importSheetActionLoading).toBe(false);
    expect(result.current.importSheetDialog).toBeNull();
    expect(result.current.importConfirm).toBeNull();

    await act(async () => {
      resolveList({ items: [] });
      await continuePromise;
    });

    expect(result.current.importConfirm).toBeNull();
    expect(result.current.importLoading).toBe(false);
  });

  it("filteredBundles narrows when setSearch is used", async () => {
    const { result } = setup();
    await waitFor(() => {
      expect(result.current.bundles.length).toBe(1);
    });
    act(() => {
      result.current.setSearch("bundle");
    });
    expect(result.current.filteredBundles).toHaveLength(1);
    act(() => {
      result.current.setSearch("missing");
    });
    expect(result.current.filteredBundles).toHaveLength(0);
  });

  it("handleSpreadsheetImport opens sheet dialog for multi-sheet workbooks", async () => {
    vi.mocked(listRulesSpreadsheetSheetNames).mockResolvedValue(["Alpha", "Beta"]);
    const { result } = setup();
    await waitFor(() => {
      expect(result.current.groups.length).toBe(2);
    });

    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });

    await act(async () => {
      await result.current.handleSpreadsheetImport({
        target: { files: [file], value: "rules.xlsx" },
      } as unknown as React.ChangeEvent<HTMLInputElement>);
    });

    expect(result.current.importSheetDialog).toMatchObject({
      sheetNames: ["Alpha", "Beta"],
      selectedSheet: "Alpha",
    });
    expect(result.current.importLoading).toBe(false);
  });

  it("handleSpreadsheetImport surfaces validation warnings for single-sheet workbooks", async () => {
    vi.mocked(listRulesSpreadsheetSheetNames).mockResolvedValue(["Only"]);
    vi.mocked(validateRulesSpreadsheetSheet).mockResolvedValue({
      ok: false,
      warnings: ["Invalid headers"],
    });
    const { result } = setup();
    await waitFor(() => {
      expect(result.current.groups.length).toBe(2);
    });

    const file = new File(["x"], "bad.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });

    await act(async () => {
      await result.current.handleSpreadsheetImport({
        target: { files: [file], value: "bad.xlsx" },
      } as unknown as React.ChangeEvent<HTMLInputElement>);
    });

    expect(result.current.importWarnings).toEqual(["Invalid headers"]);
    expect(result.current.importConfirm).toBeNull();
  });

  it("handleToggleGroupSelect and handleSelectAll manage selection state", async () => {
    const { result } = setup();
    await waitFor(() => {
      expect(result.current.groups.length).toBe(2);
    });

    act(() => {
      result.current.handleToggleGroupSelect("g1");
    });
    expect(result.current.selectedGroupIds.has("g1")).toBe(true);

    act(() => {
      result.current.handleSelectAll();
    });
    expect(result.current.selectedGroupIds.size).toBe(2);

    act(() => {
      result.current.handleSelectAll();
    });
    expect(result.current.selectedGroupIds.size).toBe(0);
  });

  it("handleBulkDelete deletes selected groups", async () => {
    const { result, mockDms } = setup();
    await waitFor(() => {
      expect(result.current.groups.length).toBe(2);
    });

    act(() => {
      result.current.handleToggleGroupSelect("g1");
      result.current.handleToggleGroupSelect("g2");
    });

    await act(async () => {
      await result.current.handleBulkDelete();
    });

    expect(mockDms.deleteGlobalRuleGroup).toHaveBeenCalledTimes(2);
    expect(result.current.selectedGroupIds.size).toBe(0);
  });

  it("handleBulkAddToBundle merges selected groups into bundle", async () => {
    const { result, mockDms } = setup();
    await waitFor(() => {
      expect(result.current.groups.length).toBe(2);
    });

    act(() => {
      result.current.handleToggleGroupSelect("g1");
    });

    await act(async () => {
      await result.current.handleBulkAddToBundle("b1");
    });

    expect(mockDms.fetchBundleMemberGroupIds).toHaveBeenCalledWith(expect.anything(), "b1");
    expect(mockDms.saveGlobalRuleBundle).toHaveBeenCalledWith(
      expect.anything(),
      expect.objectContaining({ ruleGroupIds: ["g1"] })
    );
    expect(result.current.selectedGroupIds.size).toBe(0);
  });

  describe("toasts", () => {
    const newGroup: RuleGroup = { id: "g-new", name: "New", rules: [], isGlobal: true };

    it("shows created for a new group and saved for an existing one", async () => {
      const { result } = setup();
      await waitFor(() => {
        expect(result.current.groups.length).toBe(2);
      });
      await act(async () => {
        await result.current.handleSaveGlobal(newGroup);
      });
      expect(showToast).toHaveBeenLastCalledWith({
        title: 'Created rule group "New"',
        variant: "success",
      });
      await act(async () => {
        await result.current.handleSaveGlobal({ ...newGroup, id: "g1" });
      });
      expect(showToast).toHaveBeenLastCalledWith({
        title: 'Saved rule group "New"',
        variant: "success",
      });
    });

    it("shows an error toast when the group save fails", async () => {
      const { result, mockDms } = setup();
      mockDms.saveGlobalRuleGroup.mockRejectedValueOnce(new Error("nope"));
      await act(async () => {
        await result.current.handleSaveGlobal(newGroup).catch(() => {});
      });
      expect(showToast).toHaveBeenCalledWith({
        title: 'Couldn\'t save rule group "New"',
        message: "nope",
        variant: "error",
      });
    });

    it("shows deleted toasts for a group and a bundle", async () => {
      const { result } = setup();
      await waitFor(() => {
        expect(result.current.groups.length).toBe(2);
        expect(result.current.bundles.length).toBe(1);
      });
      await act(async () => {
        await result.current.handleDelete("g1");
      });
      expect(showToast).toHaveBeenLastCalledWith({
        title: 'Deleted rule group "Alpha Rules"',
        variant: "delete",
      });
      await act(async () => {
        await result.current.handleDeleteBundle("b1");
      });
      expect(showToast).toHaveBeenLastCalledWith({
        title: 'Deleted bundle "Bundle A"',
        variant: "delete",
      });
    });

    it("shows an error toast when a delete fails", async () => {
      const { result, mockDms } = setup();
      await waitFor(() => {
        expect(result.current.groups.length).toBe(2);
      });
      mockDms.deleteGlobalRuleGroup.mockRejectedValueOnce(new Error("nope"));
      await act(async () => {
        await result.current.handleDelete("g1").catch(() => {});
      });
      expect(showToast).toHaveBeenCalledWith({
        title: 'Couldn\'t delete rule group "Alpha Rules"',
        message: "nope",
        variant: "error",
      });
    });

    it("shows created for a new bundle and saved for an existing one", async () => {
      const { result } = setup();
      await waitFor(() => {
        expect(result.current.bundles.length).toBe(1);
      });
      const bundle = { id: "b-new", name: "B", ruleGroupIds: [], isGlobal: true, bulkApply: true };
      await act(async () => {
        await result.current.handleSaveBundle(bundle);
      });
      expect(showToast).toHaveBeenLastCalledWith({
        title: 'Created bundle "B"',
        variant: "success",
      });
      await act(async () => {
        await result.current.handleSaveBundle({ ...bundle, id: "b1" });
      });
      expect(showToast).toHaveBeenLastCalledWith({
        title: 'Saved bundle "B"',
        variant: "success",
      });
    });

    it("shows toasts for bulk delete and bulk add to a bundle", async () => {
      const { result } = setup();
      await waitFor(() => {
        expect(result.current.groups.length).toBe(2);
      });
      act(() => {
        result.current.handleToggleGroupSelect("g1");
      });
      await act(async () => {
        await result.current.handleBulkAddToBundle("b1");
      });
      expect(showToast).toHaveBeenLastCalledWith({
        title: 'Added 1 rule group to "Bundle A"',
        variant: "success",
      });
      act(() => {
        result.current.handleToggleGroupSelect("g1");
      });
      await act(async () => {
        await result.current.handleBulkDelete();
      });
      expect(showToast).toHaveBeenLastCalledWith({
        title: 'Deleted "Alpha Rules"',
        variant: "delete",
      });
    });

    it("shows an error toast when adding to a bundle fails", async () => {
      const { result, mockDms } = setup();
      await waitFor(() => {
        expect(result.current.bundles.length).toBe(1);
      });
      mockDms.saveGlobalRuleBundle.mockRejectedValueOnce(new Error("nope"));
      await act(async () => {
        await result.current.handleBulkAddToBundle("b1");
      });
      expect(showToast).toHaveBeenCalledWith({
        title: "Couldn't add to the bundle",
        message: "nope",
        variant: "error",
      });
    });
  });

  it("handleConfirmImport creates groups and bundle from matched rows", async () => {
    const mockDms = createDmsMock();
    const setEditingBundle = vi.fn();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle,
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );

    await waitFor(() => {
      expect(result.current.groups.length).toBe(2);
    });

    act(() => {
      result.current.setImportConfirm({
        parsed: {
          rows: [],
          byCogniteTimeSeriesInstance: new Map(),
          byAsset: new Map(),
          warnings: [],
          schema: "range-schema",
        },
        matched: [
          {
            ruleId: "R-1",
            description: "Pressure",
            equipmentTag: "P-101",
            component: "Vessel",
            tagToMeasure: ["PI-101"],
            units: "psi",
            rowType: "max",
            maxValue: 100,
            reason: "Safety",
            reference: "Doc",
            singleTag: "PI-101",
            matchedTs: { externalId: "ts-1", name: "PI-101" } as never,
            matchAmbiguous: false,
            matchedTsCandidates: [],
          },
        ],
        allTimeseries: [],
        tsView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
        sourceFileBaseName: "rules",
      });
    });

    await act(async () => {
      await result.current.handleConfirmImport(new Map(), new Map());
    });

    expect(mockDms.saveGlobalRuleGroup).toHaveBeenCalled();
    expect(mockDms.saveGlobalRuleBundle).toHaveBeenCalled();
    expect(setEditingBundle).toHaveBeenCalled();
    expect(result.current.importConfirm).toBeNull();
    expect(showToast).toHaveBeenCalledWith({ title: 'Imported "rules"', variant: "success" });
  });

  it("imports single-sheet workbook into confirm modal", async () => {
    vi.mocked(listRulesSpreadsheetSheetNames).mockResolvedValue(["Only"]);
    vi.mocked(validateRulesSpreadsheetSheet).mockResolvedValue({ ok: true, warnings: [] });
    vi.mocked(parseRulesSpreadsheet).mockResolvedValue({
      rows: [{ ruleId: "1", tagToMeasure: ["PI-101"] }],
      byCogniteTimeSeriesInstance: new Map(),
      byAsset: new Map(),
      warnings: [],
      schema: "range-schema",
    } as never);

    const mockClient = createMockCogniteClient();
    vi.mocked(mockClient.instances.list).mockResolvedValue({
      items: [{ externalId: "ts-1", space: "s", instanceType: "node", properties: {} }],
      nextCursor: undefined,
    } as never);

    const { result } = setup({ mockClient: mockClient as never });
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });
    await act(async () => {
      await result.current.handleSpreadsheetImport({
        target: { files: [file], value: "rules.xlsx" },
      } as unknown as React.ChangeEvent<HTMLInputElement>);
    });

    expect(result.current.importConfirm).not.toBeNull();
    expect(result.current.importSheetDialog).toBeNull();
  });

  it("handleImportSheetDialogContinue loads selected sheet", async () => {
    vi.mocked(validateRulesSpreadsheetSheet).mockResolvedValue({ ok: true, warnings: [] });
    vi.mocked(parseRulesSpreadsheet).mockResolvedValue({
      rows: [],
      byCogniteTimeSeriesInstance: new Map(),
      byAsset: new Map(),
      warnings: [],
      schema: "range-schema",
    } as never);

    const mockClient = createMockCogniteClient();
    vi.mocked(mockClient.instances.list).mockResolvedValue({
      items: [],
      nextCursor: undefined,
    } as never);
    const { result } = setup({ mockClient: mockClient as never });
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });
    act(() => {
      result.current.setImportSheetDialog({
        file,
        sheetNames: ["A", "B"],
        selectedSheet: "B",
        schemaError: null,
      });
    });

    await act(async () => {
      await result.current.handleImportSheetDialogContinue();
    });

    expect(result.current.importConfirm).not.toBeNull();
    expect(result.current.importSheetDialog).toBeNull();
  });

  it("handleClearSelection and handleBulkCreateBundle reset bulk UI state", async () => {
    const setEditingBundle = vi.fn();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle,
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: createDmsMock() as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.handleToggleGroupSelect("g1");
      result.current.setBulkAction("add-to-bundle");
      result.current.setBulkDeleteConfirm(true);
    });
    act(() => {
      result.current.handleClearSelection();
    });
    expect(result.current.selectedGroupIds.size).toBe(0);
    expect(result.current.bulkAction).toBeNull();

    act(() => {
      result.current.handleToggleGroupSelect("g1");
      result.current.handleBulkCreateBundle();
    });
    expect(setEditingBundle).toHaveBeenCalled();
  });

  it("handleSpreadsheetImport no-ops when no file is selected", async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    await act(async () => {
      await result.current.handleSpreadsheetImport({
        target: { files: [], value: "" },
      } as unknown as React.ChangeEvent<HTMLInputElement>);
    });

    expect(result.current.importSheetDialog).toBeNull();
    expect(result.current.importWarnings).toEqual([]);
  });

  it("handleSaveGlobal propagates when dmsService.saveGlobalRuleGroup throws", async () => {
    const { result, mockDms } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    vi.mocked(mockDms.saveGlobalRuleGroup).mockRejectedValueOnce(new Error("DMS save failed"));

    const group: RuleGroup = { id: "g1", name: "G", rules: [], isGlobal: true };
    await expect(act(() => result.current.handleSaveGlobal(group))).rejects.toThrow(
      /DMS save failed/
    );
  });

  it("handleDelete propagates when dmsService.deleteGlobalRuleGroup throws", async () => {
    const { result, mockDms } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    vi.mocked(mockDms.deleteGlobalRuleGroup).mockRejectedValueOnce(new Error("DMS delete failed"));

    await expect(act(() => result.current.handleDelete("g1"))).rejects.toThrow(/DMS delete failed/);
  });

  it("handleImportSheetDialogCancel clears sheet dialog state", async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });

    act(() => {
      result.current.setImportSheetDialog({
        file,
        sheetNames: ["A", "B"],
        selectedSheet: "A",
        schemaError: null,
      });
    });

    act(() => {
      result.current.handleImportSheetDialogCancel();
    });

    expect(result.current.importSheetDialog).toBeNull();
    expect(result.current.importLoading).toBe(false);
  });

  it("handleFetchRules and handleFetchBundleMembers delegate to dms", async () => {
    const { result, mockDms } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    mockDms.fetchGlobalRuleGroupFull.mockResolvedValue({ id: "g1", name: "G", rules: [] });
    mockDms.fetchBundleMemberGroupIds.mockResolvedValue(["g1"]);

    await act(async () => {
      await result.current.handleFetchRules("g1");
      await result.current.handleFetchBundleMembers("b1");
    });

    expect(mockDms.fetchGlobalRuleGroupFull).toHaveBeenCalled();
    expect(mockDms.fetchBundleMemberGroupIds).toHaveBeenCalledWith(expect.anything(), "b1");
  });

  it("handleBulkAddToBundle no-ops when bundle id is unknown", async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.handleToggleGroupSelect("g1");
    });

    await act(async () => {
      await result.current.handleBulkAddToBundle("missing-bundle");
    });

    expect(result.current.selectedGroupIds.has("g1")).toBe(true);
  });

  it("handleConfirmImport builds min/max/range rule expressions", async () => {
    const mockDms = createDmsMock();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.setImportConfirm({
        parsed: {
          rows: [],
          byCogniteTimeSeriesInstance: new Map(),
          byAsset: new Map(),
          warnings: [],
          schema: "range-schema",
        },
        matched: [
          {
            ruleId: "R-R",
            description: "Range",
            equipmentTag: "T-1",
            component: "V",
            tagToMeasure: ["PI-1"],
            units: "psi",
            rowType: "range",
            minValue: 10,
            maxValue: 20,
            reason: "R",
            reference: "Doc",
            singleTag: "PI-1",
            matchedTs: { externalId: "ts-r", name: "PI-1" } as never,
            matchAmbiguous: false,
            matchedTsCandidates: [],
          },
          {
            ruleId: "R-MIN",
            description: "Min",
            equipmentTag: "T-2",
            component: "V",
            tagToMeasure: ["PI-2"],
            units: "psi",
            rowType: "min",
            minValue: 5,
            reason: "R",
            reference: "Doc",
            singleTag: "PI-2",
            matchedTs: { externalId: "ts-min", name: "PI-2" } as never,
            matchAmbiguous: false,
            matchedTsCandidates: [],
          },
          {
            ruleId: "R-MAX",
            description: "Max",
            equipmentTag: "T-3",
            component: "V",
            tagToMeasure: ["PI-3"],
            units: "psi",
            rowType: "max",
            maxValue: 99,
            reason: "R",
            reference: "Doc",
            singleTag: "PI-3",
            matchedTs: { externalId: "ts-max", name: "PI-3" } as never,
            matchAmbiguous: false,
            matchedTsCandidates: [],
          },
        ],
        allTimeseries: [],
        tsView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
        sourceFileBaseName: "rules",
      });
    });

    await act(async () => {
      await result.current.handleConfirmImport(new Map(), new Map());
    });

    const allRules = mockDms.saveGlobalRuleGroup.mock.calls.flatMap(
      (call) => (call[1] as RuleGroup).rules
    );
    expect(allRules.some((r) => r.expression?.includes("latest_value < 10"))).toBe(true);
    expect(allRules.some((r) => r.expression?.includes("latest_value < 5"))).toBe(true);
    expect(allRules.some((r) => r.expression?.includes("latest_value > 99"))).toBe(true);
  });

  it("handleImportSheetDialogContinue surfaces validation errors", async () => {
    vi.mocked(validateRulesSpreadsheetSheet).mockResolvedValue({
      ok: false,
      warnings: ["Bad sheet"],
    });
    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });
    act(() => {
      result.current.setImportSheetDialog({
        file,
        sheetNames: ["A"],
        selectedSheet: "A",
        schemaError: null,
      });
    });

    await act(async () => {
      await result.current.handleImportSheetDialogContinue();
    });

    expect(result.current.importSheetDialog?.schemaError).toContain("Bad sheet");
    expect(result.current.importConfirm).toBeNull();
  });

  it("handleConfirmImport no-ops when importConfirm is null", async () => {
    const { result, mockDms } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    await act(async () => {
      await result.current.handleConfirmImport(new Map(), new Map());
    });
    expect(mockDms.saveGlobalRuleGroup).not.toHaveBeenCalled();
  });

  it("handleSaveBundle propagates when dms save fails", async () => {
    const { result, mockDms } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    vi.mocked(mockDms.saveGlobalRuleBundle).mockRejectedValueOnce(new Error("bundle save failed"));
    await expect(
      act(() =>
        result.current.handleSaveBundle({
          id: "b1",
          name: "B",
          ruleGroupIds: [],
          isGlobal: true,
        })
      )
    ).rejects.toThrow(/bundle save failed/);
  });

  it("returns all groups when search is cleared", async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    act(() => result.current.setSearch("beta"));
    expect(result.current.filteredGroups).toHaveLength(1);
    act(() => result.current.setSearch(""));
    expect(result.current.filteredGroups).toHaveLength(2);
  });

  it("handleBulkDelete no-ops when nothing selected", async () => {
    const { result, mockDms } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    await act(async () => {
      await result.current.handleBulkDelete();
    });
    expect(mockDms.deleteGlobalRuleGroup).not.toHaveBeenCalled();
  });

  it("handleSpreadsheetImport warns when workbook has no worksheets", async () => {
    vi.mocked(listRulesSpreadsheetSheetNames).mockResolvedValue([]);
    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    const file = new File(["x"], "empty.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });
    await act(async () => {
      await result.current.handleSpreadsheetImport({
        target: { files: [file], value: "empty.xlsx" },
      } as unknown as React.ChangeEvent<HTMLInputElement>);
    });

    expect(result.current.importWarnings).toEqual(["The spreadsheet has no worksheets."]);
    expect(result.current.importConfirm).toBeNull();
  });

  it("proceeds with import when timeseries list fails", async () => {
    vi.mocked(listRulesSpreadsheetSheetNames).mockResolvedValue(["Only"]);
    vi.mocked(validateRulesSpreadsheetSheet).mockResolvedValue({ ok: true, warnings: [] });
    vi.mocked(parseRulesSpreadsheet).mockResolvedValue({
      rows: [{ ruleId: "1", tagToMeasure: ["PI-101"] }],
      byCogniteTimeSeriesInstance: new Map(),
      byAsset: new Map(),
      warnings: [],
      schema: "range-schema",
    } as never);

    const mockClient = createMockCogniteClient();
    vi.mocked(mockClient.instances.list).mockRejectedValue(new Error("DMS unavailable"));

    const { result } = setup({ mockClient: mockClient as never });
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });
    await act(async () => {
      await result.current.handleSpreadsheetImport({
        target: { files: [file], value: "rules.xlsx" },
      } as unknown as React.ChangeEvent<HTMLInputElement>);
    });

    expect(result.current.importConfirm).not.toBeNull();
  });

  it("handleConfirmImport uses override timeseries selection", async () => {
    const mockDms = createDmsMock();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.setImportConfirm({
        parsed: {
          rows: [],
          byCogniteTimeSeriesInstance: new Map(),
          byAsset: new Map(),
          warnings: [],
          schema: "range-schema",
        },
        matched: [
          {
            ruleId: "R-OVR",
            description: "Override",
            equipmentTag: "T-1",
            component: "V",
            tagToMeasure: ["PI-1"],
            units: "psi",
            rowType: "max",
            maxValue: 50,
            reason: "R",
            reference: "Doc",
            singleTag: "PI-1",
            matchedTs: { externalId: "ts-old", name: "PI-1" } as never,
            matchAmbiguous: false,
            matchedTsCandidates: [],
          },
        ],
        allTimeseries: [],
        tsView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
        sourceFileBaseName: "rules",
      });
    });

    await act(async () => {
      await result.current.handleConfirmImport(
        new Map([[0, { externalId: "ts-new", name: "PI-NEW" } as never]]),
        new Map()
      );
    });

    expect(mockDms.saveGlobalRuleGroup).toHaveBeenCalled();
    const savedGroup = mockDms.saveGlobalRuleGroup.mock.calls[0]?.[1] as RuleGroup;
    expect(savedGroup.tags).toEqual(["ts-new"]);
  });

  it("handleConfirmImport resolves ambiguous matches with removals", async () => {
    const mockDms = createDmsMock();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.setImportConfirm({
        parsed: {
          rows: [],
          byCogniteTimeSeriesInstance: new Map(),
          byAsset: new Map(),
          warnings: [],
          schema: "range-schema",
        },
        matched: [
          {
            ruleId: "R-AMB",
            description: "Ambiguous",
            equipmentTag: "T-1",
            component: "V",
            tagToMeasure: ["PI-1"],
            units: "psi",
            rowType: "max",
            maxValue: 40,
            reason: "R",
            reference: "Doc",
            singleTag: "PI-1",
            matchAmbiguous: true,
            matchedTs: null,
            matchedTsCandidates: [
              { externalId: "ts-a", name: "PI-1A" } as never,
              { externalId: "ts-b", name: "PI-1B" } as never,
            ],
          },
        ],
        allTimeseries: [],
        tsView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
        sourceFileBaseName: "rules",
      });
    });

    await act(async () => {
      await result.current.handleConfirmImport(new Map(), new Map([[0, new Set(["ts-b"])]]));
    });

    const savedGroup = mockDms.saveGlobalRuleGroup.mock.calls[0]?.[1] as RuleGroup;
    expect(savedGroup.tags).toEqual(["ts-a"]);
  });

  it("handleBulkAddToBundle toggles bulkAddLoading during save", async () => {
    let resolveSave: () => void = () => {};
    const mockDms = createDmsMock();
    mockDms.fetchBundleMemberGroupIds.mockResolvedValue([]);
    mockDms.saveGlobalRuleBundle.mockImplementation(
      () =>
        new Promise<void>((resolve) => {
          resolveSave = resolve;
        })
    );

    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.handleToggleGroupSelect("g1");
    });

    let addPromise: Promise<void> | undefined;
    act(() => {
      addPromise = result.current.handleBulkAddToBundle("b1");
    });
    await waitFor(() => expect(result.current.bulkAddLoading).toBe(true));

    await act(async () => {
      resolveSave();
      await addPromise;
    });
    expect(result.current.bulkAddLoading).toBe(false);
  });

  it("handleDeleteBundle optimistically removes bundle from cache", async () => {
    const { result, mockDms, queryClient } = setup();
    await waitFor(() => expect(result.current.bundles.length).toBe(1));
    queryClient.setQueryData(ruleLibraryKeys.bundleStubs(), [
      { id: "b1", name: "Bundle A" },
      { id: "b2", name: "Bundle B" },
    ]);

    await act(async () => {
      await result.current.handleDeleteBundle("b1");
    });

    expect(mockDms.deleteGlobalRuleBundle).toHaveBeenCalledWith(expect.anything(), "b1");
    const cached = queryClient.getQueryData<Array<{ id: string }>>(ruleLibraryKeys.bundleStubs());
    expect(cached?.some((b) => b.id === "b1")).toBe(false);
  });

  it("handleConfirmImport uses singleTag when no matched timeseries", async () => {
    const mockDms = createDmsMock();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.setImportConfirm({
        parsed: {
          rows: [],
          byCogniteTimeSeriesInstance: new Map(),
          byAsset: new Map(),
          warnings: [],
          schema: "range-schema",
        },
        matched: [
          {
            ruleId: "R-TAG",
            description: "Tag only",
            equipmentTag: "T-1",
            component: "V",
            tagToMeasure: ["PI-TAG"],
            units: "psi",
            rowType: "max",
            maxValue: 12,
            reason: "R",
            reference: "Doc",
            singleTag: "PI-TAG",
            matchAmbiguous: false,
            matchedTs: null,
            matchedTsCandidates: [],
          },
        ],
        allTimeseries: [],
        tsView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
        sourceFileBaseName: "rules",
      });
    });

    await act(async () => {
      await result.current.handleConfirmImport(new Map(), new Map());
    });

    const savedGroup = mockDms.saveGlobalRuleGroup.mock.calls[0]?.[1] as RuleGroup;
    expect(savedGroup.tags).toEqual(["PI-TAG"]);
  });

  it("handleBulkDelete sets bulkDeleting while deletes run", async () => {
    let resolveDelete: () => void = () => {};
    const mockDms = createDmsMock();
    mockDms.deleteGlobalRuleGroup.mockImplementation(
      () =>
        new Promise<void>((resolve) => {
          resolveDelete = resolve;
        })
    );
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.handleToggleGroupSelect("g1");
    });

    let deletePromise: Promise<void> | undefined;
    act(() => {
      deletePromise = result.current.handleBulkDelete();
    });
    await waitFor(() => expect(result.current.bulkDeleting).toBe(true));

    await act(async () => {
      resolveDelete();
      await deletePromise;
    });
    expect(result.current.bulkDeleting).toBe(false);
  });

  it("fetchBundleMemberGroupsThrottled loads member groups", async () => {
    const mockDms = createDmsMock();
    mockDms.fetchGlobalRuleGroupFull.mockImplementation(async (_c, id) => ({
      id,
      name: id,
      rules: [],
      isGlobal: true,
    }));
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    const groups = await result.current.fetchBundleMemberGroupsThrottled(["g1", "g2"]);
    expect(groups.map((g) => g.id)).toEqual(["g1", "g2"]);
  });

  it("setBulkDeleteConfirm and bulkAction update UI state", async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    act(() => {
      result.current.setBulkDeleteConfirm(true);
      result.current.setBulkAction("add-to-bundle");
    });
    expect(result.current.bulkDeleteConfirm).toBe(true);
    expect(result.current.bulkAction).toBe("add-to-bundle");
  });

  it("filteredBundles is case-insensitive", async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.bundles.length).toBe(1));
    act(() => result.current.setSearch("BUNDLE A"));
    expect(result.current.filteredBundles).toHaveLength(1);
  });

  it("handleSelectAll selects every filtered group then handleClearSelection resets bulk UI", async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    act(() => {
      result.current.handleSelectAll();
      result.current.setBulkAction("add-to-bundle");
    });
    expect(result.current.selectedGroupIds.size).toBe(2);
    act(() => result.current.handleClearSelection());
    expect(result.current.selectedGroupIds.size).toBe(0);
    expect(result.current.bulkAction).toBeNull();
  });

  it("handleFetchRules returns global rule group from DMS", async () => {
    const { result, mockDms } = setup();
    mockDms.fetchGlobalRuleGroupFull.mockResolvedValue({
      id: "g1",
      name: "Alpha Rules",
      rules: [],
      isGlobal: true,
    });
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    const group = await result.current.handleFetchRules("g1");
    expect(group?.name).toBe("Alpha Rules");
  });

  it("handleFetchBundleMembers delegates to dms service", async () => {
    const { result, mockDms } = setup();
    mockDms.fetchBundleMemberGroupIds.mockResolvedValue(["g1", "g2"]);
    await waitFor(() => expect(result.current.bundles.length).toBe(1));
    const ids = await result.current.handleFetchBundleMembers("b1");
    expect(ids).toEqual(["g1", "g2"]);
    expect(mockDms.fetchBundleMemberGroupIds).toHaveBeenCalledWith(expect.anything(), "b1");
  });

  it("handleToggleGroupSelect deselects a previously selected group", async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    act(() => result.current.handleToggleGroupSelect("g1"));
    expect(result.current.selectedGroupIds.has("g1")).toBe(true);
    act(() => result.current.handleToggleGroupSelect("g1"));
    expect(result.current.selectedGroupIds.has("g1")).toBe(false);
  });

  it("handleImportSheetDialogContinue records schema error for invalid sheet", async () => {
    vi.mocked(validateRulesSpreadsheetSheet).mockResolvedValueOnce({
      ok: false,
      warnings: ["Sheet not found in workbook"],
    });
    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });
    act(() => {
      result.current.setImportSheetDialog({
        file,
        sheetNames: ["Rules"],
        selectedSheet: "Missing",
        schemaError: null,
      });
    });

    await act(async () => {
      await result.current.handleImportSheetDialogContinue();
    });

    expect(result.current.importSheetDialog?.schemaError).toContain("Sheet not found");
    expect(result.current.importConfirm).toBeNull();
  });

  it("completeRulesSpreadsheetLoad returns cancelled when import is aborted mid-flight", async () => {
    let resolveValidation: (value: { ok: boolean; warnings: string[] }) => void = () => {};
    vi.mocked(validateRulesSpreadsheetSheet).mockImplementation(
      () =>
        new Promise((resolve) => {
          resolveValidation = resolve;
        })
    );

    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });

    let loadPromise: Promise<{ success: boolean }> | undefined;
    act(() => {
      loadPromise = result.current.completeRulesSpreadsheetLoad(file, "Sheet1", 1);
    });

    act(() => {
      result.current.handleCancelSpreadsheetImport();
    });

    await act(async () => {
      resolveValidation({ ok: true, warnings: [] });
      const outcome = await loadPromise!;
      expect(outcome).toEqual({ success: false, cancelled: true });
    });
  });

  it("handleConfirmImport skips range rows missing thresholds and uses value fallback for min/max", async () => {
    const mockDms = createDmsMock();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.setImportConfirm({
        parsed: {
          rows: [],
          byCogniteTimeSeriesInstance: new Map(),
          byAsset: new Map(),
          warnings: [],
          schema: "range-schema",
        },
        matched: [
          {
            ruleId: "R-RANGE",
            description: "Incomplete range",
            equipmentTag: "T-1",
            component: "V",
            tagToMeasure: ["PI-1"],
            units: "psi",
            rowType: "range",
            minValue: 10,
            reason: "R",
            reference: "Doc",
            singleTag: "PI-1",
            matchedTs: { externalId: "ts-range", name: "PI-1" } as never,
            matchAmbiguous: false,
            matchedTsCandidates: [],
          },
          {
            ruleId: "R-VAL",
            description: "Value fallback",
            equipmentTag: "T-2",
            component: "V",
            tagToMeasure: ["PI-2"],
            units: "psi",
            rowType: "min",
            value: 7,
            reason: "R",
            reference: "Doc",
            singleTag: "PI-2",
            matchedTs: { externalId: "ts-val", name: "PI-2" } as never,
            matchAmbiguous: false,
            matchedTsCandidates: [],
          },
        ],
        allTimeseries: [],
        tsView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
        sourceFileBaseName: "rules",
      });
    });

    await act(async () => {
      await result.current.handleConfirmImport(new Map(), new Map());
    });

    const savedGroup = mockDms.saveGlobalRuleGroup.mock.calls
      .map((call) => call[1] as RuleGroup)
      .find((group) => group.rules.length > 0);
    expect(savedGroup?.rules.some((r) => r.expression?.includes("latest_value < 7"))).toBe(true);
    expect(
      mockDms.saveGlobalRuleGroup.mock.calls
        .flatMap((call) => (call[1] as RuleGroup).rules)
        .some((r) => r.expression?.includes("latest_value < 10"))
    ).toBe(false);
  });

  it("handleConfirmImport attaches spreadsheet metadata and builds descriptive group names", async () => {
    const mockDms = createDmsMock();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.setImportConfirm({
        parsed: {
          rows: [],
          byCogniteTimeSeriesInstance: new Map(),
          byAsset: new Map(),
          warnings: [],
          schema: "range-schema",
        },
        matched: [
          {
            ruleId: "R-42",
            description: "Pressure limit",
            equipmentTag: "T-1",
            component: "Vessel",
            tagToMeasure: ["PI-1"],
            units: "psi",
            rowType: "range",
            minValue: 10,
            maxValue: 20,
            reason: "Safety",
            reference: "Doc-1",
            singleTag: "PI-1",
            matchedTs: { externalId: "ts-meta", name: "PI-1" } as never,
            matchAmbiguous: false,
            matchedTsCandidates: [],
          },
        ],
        allTimeseries: [],
        tsView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
        sourceFileBaseName: "rules.xlsx",
      });
    });

    await act(async () => {
      await result.current.handleConfirmImport(new Map(), new Map());
    });

    const savedGroup = mockDms.saveGlobalRuleGroup.mock.calls[0]?.[1] as RuleGroup;
    expect(savedGroup.name).toContain("R-42");
    expect(savedGroup.name).toContain("Vessel");
    expect(savedGroup.rules[0]?.metadata).toMatchObject({
      description: "Pressure limit",
      basis: "Safety",
      documentReference: "Doc-1",
      component: "Vessel",
      units: "psi",
    });
  });

  it("handleConfirmImport skips ambiguous rows when all candidates are removed", async () => {
    const mockDms = createDmsMock();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.setImportConfirm({
        parsed: {
          rows: [],
          byCogniteTimeSeriesInstance: new Map(),
          byAsset: new Map(),
          warnings: [],
          schema: "range-schema",
        },
        matched: [
          {
            ruleId: "R-REMOVED",
            description: "Removed",
            equipmentTag: "T-1",
            component: "V",
            tagToMeasure: ["PI-1"],
            units: "psi",
            rowType: "max",
            maxValue: 40,
            reason: "R",
            reference: "Doc",
            singleTag: "PI-1",
            matchAmbiguous: true,
            matchedTs: null,
            matchedTsCandidates: [{ externalId: "ts-only", name: "PI-1" } as never],
          },
        ],
        allTimeseries: [],
        tsView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
        sourceFileBaseName: "rules",
      });
    });

    await act(async () => {
      await result.current.handleConfirmImport(new Map(), new Map([[0, new Set(["ts-only"])]]));
    });

    const savedGroup = mockDms.saveGlobalRuleGroup.mock.calls[0]?.[1] as RuleGroup;
    expect(savedGroup.tags).toEqual([]);
  });

  it("handleBulkAddToBundle swallows save errors and clears loading state", async () => {
    const mockDms = createDmsMock();
    mockDms.saveGlobalRuleBundle.mockRejectedValueOnce(new Error("bundle save failed"));
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.handleToggleGroupSelect("g1");
    });

    await act(async () => {
      await result.current.handleBulkAddToBundle("b1");
    });

    expect(result.current.bulkAddLoading).toBe(false);
    expect(result.current.selectedGroupIds.has("g1")).toBe(true);
  });

  it("allGroupsForBundle merges spreadsheet overlay groups", async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.setSpreadsheetImportGroupsOverlay([
        { id: "overlay-1", name: "Overlay", rules: [], isGlobal: true },
      ]);
    });

    expect(result.current.allGroupsForBundle.some((g) => g.id === "overlay-1")).toBe(true);
    expect(result.current.allGroupsForBundle.some((g) => g.id === "g1")).toBe(true);
  });

  it("getCachedGroupFull returns data previously stored in query cache", async () => {
    const { result, queryClient } = setup();
    const cached: RuleGroup = { id: "g1", name: "Cached", rules: [], isGlobal: true };
    queryClient.setQueryData(ruleLibraryKeys.groupFull("g1"), cached);
    expect(result.current.getCachedGroupFull("g1")).toEqual(cached);
    expect(result.current.getCachedGroupFull("missing")).toBeNull();
  });

  it("handleConfirmImport uses filename without extension for bundle name", async () => {
    const mockDms = createDmsMock();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.setImportConfirm({
        parsed: {
          rows: [],
          byCogniteTimeSeriesInstance: new Map(),
          byAsset: new Map(),
          warnings: [],
          schema: "range-schema",
        },
        matched: [
          {
            ruleId: "R-1",
            description: "D",
            equipmentTag: "T",
            component: "C",
            tagToMeasure: ["PI"],
            units: "psi",
            rowType: "max",
            maxValue: 1,
            reason: "R",
            reference: "Doc",
            singleTag: "PI",
            matchedTs: { externalId: "ts-1", name: "PI" } as never,
            matchAmbiguous: false,
            matchedTsCandidates: [],
          },
        ],
        allTimeseries: [],
        tsView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
        sourceFileBaseName: "my-rules",
      });
    });

    await act(async () => {
      await result.current.handleConfirmImport(new Map(), new Map());
    });

    expect(mockDms.saveGlobalRuleBundle).toHaveBeenCalledWith(
      expect.anything(),
      expect.objectContaining({ name: "my-rules" }),
      expect.anything()
    );
  });

  it("handleConfirmImport uses max row value fallback when maxValue is undefined", async () => {
    const mockDms = createDmsMock();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.setImportConfirm({
        parsed: {
          rows: [],
          byCogniteTimeSeriesInstance: new Map(),
          byAsset: new Map(),
          warnings: [],
          schema: "range-schema",
        },
        matched: [
          {
            ruleId: "R-MAX-VAL",
            description: "Max fallback",
            equipmentTag: "T-1",
            component: "V",
            tagToMeasure: ["PI-1"],
            units: "psi",
            rowType: "max",
            value: 88,
            reason: "R",
            reference: "Doc",
            singleTag: "PI-1",
            matchedTs: { externalId: "ts-max-val", name: "PI-1" } as never,
            matchAmbiguous: false,
            matchedTsCandidates: [],
          },
        ],
        allTimeseries: [],
        tsView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
        sourceFileBaseName: "rules",
      });
    });

    await act(async () => {
      await result.current.handleConfirmImport(new Map(), new Map());
    });

    const allRules = mockDms.saveGlobalRuleGroup.mock.calls.flatMap(
      (call) => (call[1] as RuleGroup).rules
    );
    expect(allRules.some((r) => r.expression?.includes("latest_value > 88"))).toBe(true);
  });

  it("completeRulesSpreadsheetLoad paginates timeseries instances", async () => {
    vi.mocked(listRulesSpreadsheetSheetNames).mockResolvedValue(["Only"]);
    vi.mocked(validateRulesSpreadsheetSheet).mockResolvedValue({ ok: true, warnings: [] });
    vi.mocked(parseRulesSpreadsheet).mockResolvedValue({
      rows: [{ ruleId: "1", tagToMeasure: ["PI-101"] }],
      byCogniteTimeSeriesInstance: new Map(),
      byAsset: new Map(),
      warnings: [],
      schema: "range-schema",
    } as never);

    const listMock = vi
      .fn()
      .mockResolvedValueOnce({
        items: [{ externalId: "ts-1", space: "s", instanceType: "node", properties: {} }],
        nextCursor: "page-2",
      })
      .mockResolvedValueOnce({
        items: [{ externalId: "ts-2", space: "s", instanceType: "node", properties: {} }],
        nextCursor: undefined,
      });
    const mockClient = createMockCogniteClient();
    vi.mocked(mockClient.instances.list).mockImplementation(listMock as never);

    const { result } = setup({ mockClient: mockClient as never });
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });

    await act(async () => {
      await result.current.handleSpreadsheetImport({
        target: { files: [file], value: "rules.xlsx" },
      } as unknown as React.ChangeEvent<HTMLInputElement>);
    });

    expect(listMock).toHaveBeenCalledTimes(2);
    expect(result.current.importConfirm?.allTimeseries.length).toBe(2);
  });

  it("handleConfirmImport treats override with empty externalId as no tags", async () => {
    const mockDms = createDmsMock();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.setImportConfirm({
        parsed: {
          rows: [],
          byCogniteTimeSeriesInstance: new Map(),
          byAsset: new Map(),
          warnings: [],
          schema: "range-schema",
        },
        matched: [
          {
            ruleId: "R-EMPTY",
            description: "Empty override",
            equipmentTag: "T-1",
            component: "V",
            tagToMeasure: ["PI-1"],
            units: "psi",
            rowType: "max",
            maxValue: 12,
            reason: "R",
            reference: "Doc",
            singleTag: "PI-1",
            matchedTs: { externalId: "ts-old", name: "PI-1" } as never,
            matchAmbiguous: false,
            matchedTsCandidates: [],
          },
        ],
        allTimeseries: [],
        tsView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
        sourceFileBaseName: "rules",
      });
    });

    await act(async () => {
      await result.current.handleConfirmImport(
        new Map([[0, { externalId: "", name: "PI-1" } as never]]),
        new Map()
      );
    });

    const savedGroup = mockDms.saveGlobalRuleGroup.mock.calls[0]?.[1] as RuleGroup;
    expect(savedGroup.tags).toEqual([]);
  });

  it("handleSaveGlobal closes editor via setEditingGroup callback", async () => {
    const setEditingGroup = vi.fn();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup,
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: createDmsMock() as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    await act(async () => {
      await result.current.handleSaveGlobal({
        id: "g1",
        name: "G",
        rules: [],
        isGlobal: true,
      });
    });
    expect(setEditingGroup).toHaveBeenCalledWith(null);
  });

  it("handleImportSheetDialogCancel clears sheet dialog via cancel handler", async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });
    act(() => {
      result.current.setImportSheetDialog({
        file,
        sheetNames: ["A"],
        selectedSheet: "A",
        schemaError: "bad",
      });
    });
    act(() => {
      result.current.handleImportSheetDialogCancel();
    });
    expect(result.current.importSheetDialog).toBeNull();
  });

  it("handleConfirmImport does not create bundle when no groups are produced", async () => {
    const mockDms = createDmsMock();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.setImportConfirm({
        parsed: {
          rows: [],
          byCogniteTimeSeriesInstance: new Map(),
          byAsset: new Map(),
          warnings: [],
          schema: "range-schema",
        },
        matched: [],
        allTimeseries: [],
        tsView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
        sourceFileBaseName: "rules",
      });
    });

    await act(async () => {
      await result.current.handleConfirmImport(new Map(), new Map());
    });

    expect(mockDms.saveGlobalRuleGroup).not.toHaveBeenCalled();
    expect(mockDms.saveGlobalRuleBundle).not.toHaveBeenCalled();
  });

  it("handleSaveBundle clears spreadsheet import overlay", async () => {
    const { result, mockDms } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    act(() => {
      result.current.setSpreadsheetImportGroupsOverlay([
        { id: "overlay", name: "Overlay", rules: [], isGlobal: true },
      ]);
    });
    await act(async () => {
      await result.current.handleSaveBundle({
        id: "b1",
        name: "B",
        ruleGroupIds: [],
        isGlobal: true,
      });
    });
    expect(mockDms.saveGlobalRuleBundle).toHaveBeenCalled();
    expect(result.current.spreadsheetImportGroupsOverlay).toBeNull();
  });

  it("handleBulkCreateBundle clears selection after seeding a new bundle", async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));
    act(() => {
      result.current.handleToggleGroupSelect("g1");
      result.current.handleBulkCreateBundle();
    });
    expect(result.current.selectedGroupIds.size).toBe(0);
  });

  it("getCachedGroupFull returns undefined when group is not cached", async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBeGreaterThan(0));
    expect(result.current.getCachedGroupFull("not-in-cache")).toBeNull();
  });

  it("handleDeleteBundle propagates when dms delete fails", async () => {
    const { result, mockDms } = setup();
    await waitFor(() => expect(result.current.bundles.length).toBeGreaterThan(0));
    mockDms.deleteGlobalRuleBundle.mockRejectedValueOnce(new Error("delete failed"));
    await expect(
      act(async () => {
        await result.current.handleDeleteBundle("b1");
      })
    ).rejects.toThrow("delete failed");
  });

  it("completeRulesSpreadsheetLoad returns cancelled after parse when import is aborted", async () => {
    let resolveParse: (value: ParsedRulesSpreadsheet) => void = () => {};
    vi.mocked(validateRulesSpreadsheetSheet).mockResolvedValue({ ok: true, warnings: [] });
    vi.mocked(parseRulesSpreadsheet).mockImplementation(
      () =>
        new Promise((resolve) => {
          resolveParse = resolve;
        })
    );

    const { result } = setup();
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });

    let loadPromise: Promise<{ success: boolean; cancelled?: boolean }> | undefined;
    act(() => {
      loadPromise = result.current.completeRulesSpreadsheetLoad(file, "Sheet1", 1);
    });

    act(() => {
      result.current.handleCancelSpreadsheetImport();
    });

    await act(async () => {
      resolveParse({
        rows: [],
        byCogniteTimeSeriesInstance: new Map(),
        byAsset: new Map(),
        warnings: [],
        schema: "range-schema",
      });
      const outcome = await loadPromise!;
      expect(outcome).toEqual({ success: false, cancelled: true });
    });
  });

  it("handleConfirmImport skips rows with no tag sources", async () => {
    const mockDms = createDmsMock();
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      {
        mockClient: createMockCogniteClient(),
        blueprintService: blueprintStub(),
        dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
      }
    );
    await waitFor(() => expect(result.current.groups.length).toBe(2));

    act(() => {
      result.current.setImportConfirm({
        parsed: {
          rows: [],
          byCogniteTimeSeriesInstance: new Map(),
          byAsset: new Map(),
          warnings: [],
          schema: "range-schema",
        },
        matched: [
          {
            ruleId: "R-NO-TAG",
            description: "No tag",
            equipmentTag: "E-1",
            component: "V",
            tagToMeasure: [],
            units: "psi",
            rowType: "max",
            maxValue: 10,
            reason: "R",
            reference: "Doc",
            singleTag: "",
            matchAmbiguous: false,
            matchedTs: null,
            matchedTsCandidates: [],
          },
        ],
        allTimeseries: [],
        tsView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
        sourceFileBaseName: "rules",
      });
    });

    await act(async () => {
      await result.current.handleConfirmImport(new Map(), new Map());
    });

    expect(mockDms.saveGlobalRuleGroup).toHaveBeenCalled();
    const savedGroup = mockDms.saveGlobalRuleGroup.mock.calls[0]?.[1] as RuleGroup;
    expect(savedGroup.tags ?? []).toEqual([]);
  });

  it("handleImportSheetDialogContinue no-ops when sheet dialog is closed", async () => {
    const { result } = renderHookWithProviders(
      () =>
        useRuleLibraryViewModel({
          fileInputRef: noopRef,
          setEditingGroup: vi.fn(),
          setEditingBundle: vi.fn(),
        }),
      { mockClient: createMockCogniteClient(), blueprintService: blueprintStub() }
    );

    await act(async () => {
      await result.current.handleImportSheetDialogContinue();
    });

    expect(result.current.importSheetDialog).toBeNull();
  });
});
