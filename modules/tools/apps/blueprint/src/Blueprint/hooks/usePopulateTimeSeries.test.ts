import { createMockCogniteClient } from "@/test-utils";
import { renderHookWithProviders } from "@/test-utils";
import * as cdfUtils from "@/utils/cdf";
import * as cdmHelpers from "@/utils/cdf/cdm-helpers";
import * as dmsConcurrency from "@/utils/cdf/dms-concurrency";
import * as reactUtils from "@/utils/react";
import { act, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { UNLINKED_POPULATE_SHAPE_ID, usePopulateTimeSeries } from "./usePopulateTimeSeries";

/** This project marks duplicate time series copies with `copy-` (`customerConfig.hiddenTimeSeriesPrefixes`). */
vi.mock("@/config/customerSettings", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/config/customerSettings")>()),
  getHiddenTimeSeriesPrefixes: () => ["copy-"],
}));

// Consumed via a direct hook import; mocking it avoids building the full provider tree for this test.
vi.mock("@/contexts/AppConfigContext", async () => {
  const { getAppSettingsFromNode } = await import("@/Blueprint/service/app-settings.service");
  return {
    useAppConfig: () => ({
      config: getAppSettingsFromNode(),
      application: {},
      accessControl: { superuserGroupIds: [], editorGroupIds: [] },
      isLoading: false,
      canEdit: false,
      setConfig: vi.fn(),
      setAccessControl: vi.fn(),
    }),
  };
});

// Consumed via direct hook import; stubbed so test controls SDK client instance and loading state.
vi.mock("@/utils/react", () => ({
  CACHE_STALE_TIME: { MEDIUM: 60_000, SHORT: 30_000, LONG: 300_000 },
  useSDK: vi.fn(),
}));

// Pins generated IDs so assertions are deterministic.
vi.mock("uuid", () => ({
  v4: vi.fn(() => "uuid-fixed"),
}));

describe("usePopulateTimeSeries", () => {
  const assetShapes = [
    {
      shapeId: "shape-1",
      assetExternalId: "asset-a",
      assetName: "Asset A",
    },
  ];

  beforeEach(() => {
    vi.clearAllMocks();
    vi.spyOn(dmsConcurrency, "withDmsLeafRetry").mockImplementation((_label, fn) => fn());
    vi.spyOn(dmsConcurrency, "withDmsRetry").mockImplementation((_label, fn) => fn());
    vi.spyOn(cdmHelpers, "searchTimeSeries").mockResolvedValue([]);
  });

  it("does not fetch when modal is closed", () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn();
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });

    renderHookWithProviders(
      () =>
        usePopulateTimeSeries(assetShapes, new Set(), {
          ruleTags: ["SITE_A.L4.CO.FN1"],
          isOpen: false,
        }),
      { mockClient: client }
    );

    expect(client.instances.list).not.toHaveBeenCalled();
    expect(cdmHelpers.searchTimeSeries).not.toHaveBeenCalled();
  });

  it("is idle when no asset shapes provided", () => {
    vi.mocked(reactUtils.useSDK).mockReturnValue({
      sdk: createMockCogniteClient(),
      isLoading: false,
    });

    const { result } = renderHookWithProviders(() => usePopulateTimeSeries([]), {
      mockClient: createMockCogniteClient(),
    });

    expect(result.current.isLoading).toBe(false);
    expect(result.current.isLoadingLinked).toBe(false);
    expect(result.current.isLoadingUnlinked).toBe(false);
    expect(result.current.assetsWithTs).toEqual([]);
  });

  it("fetches linked timeseries and exposes selection helpers", async () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockResolvedValue({
      items: [{ externalId: "ts-node-1" }],
      nextCursor: undefined,
    });

    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });
    vi.spyOn(cdfUtils, "extractInstanceProps").mockReturnValue({
      externalId: "ts-1",
      assets: [{ space: "cdf_cdm", externalId: "asset-a" }],
    } as never);

    const { result } = renderHookWithProviders(() => usePopulateTimeSeries(assetShapes), {
      mockClient: client,
    });

    await waitFor(() => expect(result.current.assetsWithTs).toHaveLength(1));
    expect(result.current.assetsWithTs[0].timeseries[0].externalId).toBe("ts-1");

    act(() => {
      result.current.toggleItem("shape-1", "ts-1");
    });
    expect(result.current.isSelected("shape-1", "ts-1")).toBe(true);
    expect(result.current.selections).toHaveLength(1);

    act(() => {
      result.current.toggleItem("shape-1", "ts-1");
      result.current.selectAllForAsset("shape-1", result.current.assetsWithTs[0].timeseries);
      result.current.deselectAllForAsset("shape-1", result.current.assetsWithTs[0].timeseries);
      result.current.resetSelections();
    });
    expect(result.current.selections).toHaveLength(0);
  });

  it("collapses duplicate tags to one canonical instance per asset", async () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockResolvedValue({
      items: [{ externalId: "ts-node-1" }, { externalId: "ts-node-2" }],
      nextCursor: undefined,
    });
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });
    vi.spyOn(cdfUtils, "extractInstanceProps")
      .mockReturnValueOnce({
        externalId: "copy-SITE_A.L4.CO.FN1",
        name: "SITE_A.L4.CO.FN1",
        assets: [{ space: "cdf_cdm", externalId: "asset-a" }],
      } as never)
      .mockReturnValueOnce({
        externalId: "SITE_A.L4.CO.FN1",
        name: "SITE_A.L4.CO.FN1",
        assets: [{ space: "cdf_cdm", externalId: "asset-a" }],
      } as never);
    // Only the copy has a reading (answered by its node at the SDK boundary).
    client.datapoints.retrieveLatest = vi.fn().mockResolvedValue([
      {
        instanceId: { space: "cdf_cdm", externalId: "copy-SITE_A.L4.CO.FN1" },
        isString: false,
        datapoints: [{ timestamp: new Date(1), value: 1 }],
      },
    ]) as never;

    const { result } = renderHookWithProviders(() => usePopulateTimeSeries(assetShapes), {
      mockClient: client,
    });

    await waitFor(() => expect(result.current.assetsWithTs).toHaveLength(1));
    expect(result.current.assetsWithTs[0].timeseries).toHaveLength(1);
    expect(result.current.assetsWithTs[0].timeseries[0].externalId).toBe("SITE_A.L4.CO.FN1");
  });

  it("skips toggle for already-existing timeseries tags on canvas", async () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockResolvedValue({
      items: [{ externalId: "ts-node-1" }],
      nextCursor: undefined,
    });
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });
    vi.spyOn(cdfUtils, "extractInstanceProps").mockReturnValue({
      externalId: "copy-ts-existing",
      name: "SITE_A.L4.CO.FN1",
      assets: [{ space: "cdf_cdm", externalId: "asset-a" }],
    } as never);

    const { result } = renderHookWithProviders(
      () =>
        usePopulateTimeSeries(assetShapes, new Set(["legacy-ts-existing"]), {
          canvasTsTags: new Set(["SITE_A.L4.CO.FN1"]),
        }),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.assetsWithTs).toHaveLength(1));

    act(() => {
      result.current.toggleItem(
        "shape-1",
        "copy-ts-existing",
        result.current.assetsWithTs[0].timeseries[0]
      );
    });
    expect(result.current.isSelected("shape-1", "copy-ts-existing")).toBe(false);
  });

  it("buildRuleGroups creates threshold rules from spreadsheet rows", async () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockResolvedValue({
      items: [{ externalId: "ts-node-1" }],
      nextCursor: undefined,
    });
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });
    vi.spyOn(cdfUtils, "extractInstanceProps").mockReturnValue({
      externalId: "ts-1",
      assets: [{ space: "cdf_cdm", externalId: "asset-a" }],
    } as never);

    const { result } = renderHookWithProviders(() => usePopulateTimeSeries(assetShapes), {
      mockClient: client,
    });

    await waitFor(() => expect(result.current.assetsWithTs).toHaveLength(1));

    act(() => {
      result.current.toggleItem("shape-1", "ts-1");
    });

    const rulesMap = new Map([
      [
        "ts-1",
        [
          {
            ruleId: "R-1",
            equipmentTag: "EQ-1",
            tagToMeasure: ["TI-100"],
            rowType: "max" as const,
            value: 100,
            description: "High temp",
            reason: "Safety",
            reference: "DOC-1",
            component: "C1",
            units: "C",
          },
        ],
      ],
    ]);

    const { ruleGroups, shapeAssignments } = result.current.buildRuleGroups(rulesMap, true);
    expect(ruleGroups).toHaveLength(1);
    expect(ruleGroups[0].name).toBe("R-1");
    expect(ruleGroups[0].isGlobal).toBe(true);
    expect(ruleGroups[0].rules[0].expression).toBe("latest_value > 100");
    expect(shapeAssignments["shape-1"]).toContain(ruleGroups[0].id);
    // Scope is the series' externalId (what the new chip links to), like every other path.
    expect(ruleGroups[0].tags).toEqual(["ts-1"]);
  });

  it("preSelectFromRules selects matching spreadsheet timeseries", async () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockResolvedValue({
      items: [{ externalId: "ts-node-1" }],
      nextCursor: undefined,
    });
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });
    vi.spyOn(cdfUtils, "extractInstanceProps").mockReturnValue({
      externalId: "ts-1",
      assets: [{ space: "cdf_cdm", externalId: "asset-a" }],
    } as never);

    const { result } = renderHookWithProviders(() => usePopulateTimeSeries(assetShapes), {
      mockClient: client,
    });

    await waitFor(() => expect(result.current.assetsWithTs).toHaveLength(1));

    act(() => {
      result.current.preSelectFromRules(new Map([["ts-1", [] as never]]));
    });

    expect(result.current.isSelected("shape-1", "ts-1")).toBe(true);
  });

  it("keeps hand-made choices when the filter changes, and clears only the filter's picks", async () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockResolvedValue({
      items: [{ externalId: "ts-node-1" }],
      nextCursor: undefined,
    });
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });
    vi.spyOn(cdfUtils, "extractInstanceProps").mockReturnValue({
      externalId: "ts-1",
      assets: [{ space: "cdf_cdm", externalId: "asset-a" }],
    } as never);

    const { result } = renderHookWithProviders(() => usePopulateTimeSeries(assetShapes), {
      mockClient: client,
    });
    await waitFor(() => expect(result.current.assetsWithTs).toHaveLength(1));

    // A filter picks ts-1, then switching to "No filter" drops that pick again.
    act(() => result.current.preSelectFromRules(new Map([["ts-1", [] as never]])));
    expect(result.current.isSelected("shape-1", "ts-1")).toBe(true);
    act(() => result.current.preSelectFromRules(new Map()));
    expect(result.current.isSelected("shape-1", "ts-1")).toBe(false);

    // Picked by hand: survives filter changes in both directions.
    act(() => result.current.toggleItem("shape-1", "ts-1"));
    act(() => result.current.preSelectFromRules(new Map([["other", [] as never]])));
    act(() => result.current.preSelectFromRules(new Map()));
    expect(result.current.isSelected("shape-1", "ts-1")).toBe(true);

    // Unpicked by hand: a filter that matches it does not bring it back.
    act(() => result.current.toggleItem("shape-1", "ts-1"));
    act(() => result.current.preSelectFromRules(new Map([["ts-1", [] as never]])));
    expect(result.current.isSelected("shape-1", "ts-1")).toBe(false);
  });

  it("exposes linked and unlinked loading flags independently", async () => {
    let resolveLinked: (value: { items: unknown[]; nextCursor?: string }) => void;
    const linkedPromise = new Promise<{ items: unknown[]; nextCursor?: string }>((resolve) => {
      resolveLinked = resolve;
    });
    let resolveSearch: (value: never[]) => void;
    const searchPromise = new Promise<never[]>((resolve) => {
      resolveSearch = resolve;
    });

    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockImplementation(() => linkedPromise);
    vi.spyOn(cdmHelpers, "searchTimeSeries").mockImplementation(() => searchPromise);

    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });

    const { result } = renderHookWithProviders(
      () =>
        usePopulateTimeSeries(assetShapes, new Set(), {
          ruleTags: ["SITE_A.L4.CO.FN1"],
        }),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isLoadingLinked).toBe(true));
    expect(result.current.isLoadingUnlinked).toBe(true);

    resolveLinked!({
      items: [{ externalId: "ts-node-1" }],
      nextCursor: undefined,
    });
    resolveSearch!([]);
    vi.spyOn(cdfUtils, "extractInstanceProps").mockReturnValue({
      externalId: "SITE_A.L4.CO.FN1",
      name: "SITE_A.L4.CO.FN1",
      assets: [{ space: "cdf_cdm", externalId: "asset-a" }],
    } as never);

    await waitFor(() => expect(result.current.isLoadingLinked).toBe(false));
    await waitFor(() => expect(result.current.isLoadingUnlinked).toBe(false));
  });

  it("resolves unlinked rule tags via substring name search and subtracts linked by name", async () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockResolvedValue({
      items: [{ externalId: "linked-node" }],
      nextCursor: undefined,
    });

    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });
    vi.spyOn(cdfUtils, "extractInstanceProps").mockReturnValue({
      externalId: "copy-SITE_A.L4.CO.FN1",
      name: "SITE_A.L4.CO.FN1",
      assets: [{ space: "cdf_cdm", externalId: "asset-a" }],
    } as never);

    vi.spyOn(cdmHelpers, "searchTimeSeries").mockImplementation(async (_sdk, query) => {
      if (query === "SITE_A.L4.CO.FN1") {
        return [];
      }
      if (query === "SITE_A.L4.CO.FN2") {
        return [
          {
            externalId: "SITE_A.L4.CO.FN2",
            name: "SITE_A.L4.CO.FN2",
            space: "cdf_cdm",
          },
          {
            externalId: "copy-SITE_A.L4.CO.FN2",
            name: "SITE_A.L4.CO.FN2",
            space: "cdf_cdm",
          },
        ] as never;
      }
      return [];
    });

    const { result } = renderHookWithProviders(
      () =>
        usePopulateTimeSeries(assetShapes, new Set(), {
          ruleTags: ["SITE_A.L4.CO.FN1", "SITE_A.L4.CO.FN2"],
        }),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.assetsWithTs).toHaveLength(1));
    await waitFor(() => expect(result.current.unlinkedTimeseries).toHaveLength(1));
    expect(result.current.unlinkedTimeseries[0].externalId).toBe("SITE_A.L4.CO.FN2");
    expect(client.instances.list).toHaveBeenCalledTimes(1);
    expect(cdmHelpers.searchTimeSeries).toHaveBeenCalled();
  });

  it("preSelectFromRules picks linked matches but leaves unlinked matches opt-in", async () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockResolvedValue({
      items: [{ externalId: "linked-node" }],
      nextCursor: undefined,
    });
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });
    vi.spyOn(cdfUtils, "extractInstanceProps").mockReturnValue({
      externalId: "copy-SITE_A.L4.CO.FN1",
      name: "SITE_A.L4.CO.FN1",
      assets: [{ space: "cdf_cdm", externalId: "asset-a" }],
    } as never);
    vi.spyOn(cdmHelpers, "searchTimeSeries").mockImplementation(async (_sdk, query) =>
      query === "SITE_A.L4.CO.FN2"
        ? ([
            { externalId: "SITE_A.L4.CO.FN2", name: "SITE_A.L4.CO.FN2", space: "cdf_cdm" },
          ] as never)
        : []
    );

    const { result } = renderHookWithProviders(
      () =>
        usePopulateTimeSeries(assetShapes, new Set(), {
          ruleTags: ["SITE_A.L4.CO.FN1", "SITE_A.L4.CO.FN2"],
        }),
      { mockClient: client }
    );
    await waitFor(() => expect(result.current.assetsWithTs).toHaveLength(1));
    await waitFor(() => expect(result.current.unlinkedTimeseries).toHaveLength(1));

    act(() =>
      result.current.preSelectFromRules(
        new Map([
          ["copy-SITE_A.L4.CO.FN1", [] as never],
          ["SITE_A.L4.CO.FN2", [] as never],
        ])
      )
    );

    expect(result.current.isSelected("shape-1", "copy-SITE_A.L4.CO.FN1")).toBe(true);
    expect(result.current.isSelected(UNLINKED_POPULATE_SHAPE_ID, "SITE_A.L4.CO.FN2")).toBe(false);
    expect(result.current.selections.map((s) => s.shapeId)).toEqual(["shape-1"]);

    // Picking the unlinked one by hand still works.
    act(() => result.current.toggleItem(UNLINKED_POPULATE_SHAPE_ID, "SITE_A.L4.CO.FN2"));
    expect(result.current.isSelected(UNLINKED_POPULATE_SHAPE_ID, "SITE_A.L4.CO.FN2")).toBe(true);
  });

  it("matches rule tags as substrings of time series names (U180011 example)", async () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockResolvedValue({ items: [], nextCursor: undefined });
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });

    const tag = "U180011.NA_ICAP_PPM";
    const fullName = "SITE_A.L4.MI.U180011.NA_ICAP_PPM";

    vi.spyOn(cdmHelpers, "searchTimeSeries").mockImplementation(async (_sdk, query) => {
      if (query !== tag) return [];
      return [
        { externalId: fullName, name: fullName, space: "cdf_cdm" },
        { externalId: "noise", name: "OTHER.SERIES", space: "cdf_cdm" },
      ] as never;
    });

    const { result } = renderHookWithProviders(
      () =>
        usePopulateTimeSeries([], new Set(), {
          ruleTags: [tag],
        }),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.unlinkedTimeseries).toHaveLength(1));
    expect(result.current.unlinkedTimeseries[0].name).toBe(fullName);
  });

  it("selectAllLinked selects time series across multiple assets and skips ones on canvas", async () => {
    const multiAssetShapes = [
      {
        shapeId: "shape-1",
        assetExternalId: "asset-a",
        assetName: "Asset A",
      },
      {
        shapeId: "shape-2",
        assetExternalId: "asset-b",
        assetName: "Asset B",
      },
    ];

    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockResolvedValue({
      items: [
        { externalId: "ts-node-1" },
        { externalId: "ts-node-2" },
        { externalId: "ts-node-3" },
      ],
      nextCursor: undefined,
    });
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });
    vi.spyOn(cdfUtils, "extractInstanceProps").mockImplementation((node: unknown) => {
      const ext = (node as { externalId: string }).externalId;
      if (ext === "ts-node-1") {
        return {
          externalId: "ts-1",
          name: "TS 1",
          assets: [{ space: "cdf_cdm", externalId: "asset-a" }],
        } as never;
      }
      if (ext === "ts-node-2") {
        return {
          externalId: "ts-2",
          name: "TS 2",
          assets: [{ space: "cdf_cdm", externalId: "asset-a" }],
        } as never;
      }
      return {
        externalId: "ts-3",
        name: "TS 3",
        assets: [{ space: "cdf_cdm", externalId: "asset-b" }],
      } as never;
    });

    const { result } = renderHookWithProviders(
      () => usePopulateTimeSeries(multiAssetShapes, new Set(["ts-2"])),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.assetsWithTs).toHaveLength(2));

    act(() => {
      result.current.selectAllLinked(result.current.assetsWithTs);
    });

    expect(result.current.isSelected("shape-1", "ts-1")).toBe(true);
    expect(result.current.isSelected("shape-1", "ts-2")).toBe(false);
    expect(result.current.isSelected("shape-2", "ts-3")).toBe(true);
    expect(result.current.selections).toHaveLength(2);
    expect(result.current.selections).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          shapeId: "shape-1",
          timeseries: expect.objectContaining({ externalId: "ts-1" }),
        }),
        expect.objectContaining({
          shapeId: "shape-2",
          timeseries: expect.objectContaining({ externalId: "ts-3" }),
        }),
      ])
    );
  });

  it("deselectAllLinked clears selections across multiple assets including picks from preSelectFromRules", async () => {
    const multiAssetShapes = [
      {
        shapeId: "shape-1",
        assetExternalId: "asset-a",
        assetName: "Asset A",
      },
      {
        shapeId: "shape-2",
        assetExternalId: "asset-b",
        assetName: "Asset B",
      },
    ];

    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockResolvedValue({
      items: [{ externalId: "ts-node-1" }, { externalId: "ts-node-2" }],
      nextCursor: undefined,
    });
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });
    vi.spyOn(cdfUtils, "extractInstanceProps").mockImplementation((node: unknown) => {
      const ext = (node as { externalId: string }).externalId;
      if (ext === "ts-node-1") {
        return {
          externalId: "ts-1",
          name: "TS 1",
          assets: [{ space: "cdf_cdm", externalId: "asset-a" }],
        } as never;
      }
      return {
        externalId: "ts-2",
        name: "TS 2",
        assets: [{ space: "cdf_cdm", externalId: "asset-b" }],
      } as never;
    });

    const { result } = renderHookWithProviders(() => usePopulateTimeSeries(multiAssetShapes), {
      mockClient: client,
    });

    await waitFor(() => expect(result.current.assetsWithTs).toHaveLength(2));

    // 1. Picks made via preSelectFromRules
    act(() => {
      result.current.preSelectFromRules(
        new Map([
          ["ts-1", [] as never],
          ["ts-2", [] as never],
        ])
      );
    });
    expect(result.current.isSelected("shape-1", "ts-1")).toBe(true);
    expect(result.current.isSelected("shape-2", "ts-2")).toBe(true);
    expect(result.current.selections).toHaveLength(2);

    // deselectAllLinked clears picks made via preSelectFromRules
    act(() => {
      result.current.deselectAllLinked(result.current.assetsWithTs);
    });
    expect(result.current.isSelected("shape-1", "ts-1")).toBe(false);
    expect(result.current.isSelected("shape-2", "ts-2")).toBe(false);
    expect(result.current.selections).toHaveLength(0);

    // 2. Picks made via selectAllLinked (reset selections first to clear manualDeselected)
    act(() => {
      result.current.resetSelections();
      result.current.selectAllLinked(result.current.assetsWithTs);
    });
    expect(result.current.isSelected("shape-1", "ts-1")).toBe(true);
    expect(result.current.isSelected("shape-2", "ts-2")).toBe(true);
    expect(result.current.selections).toHaveLength(2);

    // deselectAllLinked clears them
    act(() => {
      result.current.deselectAllLinked(result.current.assetsWithTs);
    });
    expect(result.current.isSelected("shape-1", "ts-1")).toBe(false);
    expect(result.current.isSelected("shape-2", "ts-2")).toBe(false);
    expect(result.current.selections).toHaveLength(0);
  });
});
