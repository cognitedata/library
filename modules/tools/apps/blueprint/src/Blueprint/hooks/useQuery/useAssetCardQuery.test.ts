import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import * as cdfUtils from "@/utils/cdf";
import * as cdmHelpers from "@/utils/cdf/cdm-helpers";
import * as timeseriesUtils from "@/utils/timeseries";
import * as appSdk from "@cognite/app-sdk/react";
import { waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  getTrendTimeDomain,
  useAssetDetailsQuery,
  useAssetSparklineQuery,
  useAssetTimeSeriesQuery,
  useTimeSeriesDetailQuery,
  useTimeSeriesTrendQuery,
} from "./useAssetCardQuery";

/** This project marks duplicate time series copies with `copy-` (`customerConfig.hiddenTimeSeriesPrefixes`). */
vi.mock("@/config/customerSettings", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/config/customerSettings")>()),
  getHiddenTimeSeriesPrefixes: () => ["copy-"],
}));

// External SDK hook import; stubbed to inject a controllable mock client without full auth providers.
vi.mock("@cognite/app-sdk/react", () => ({
  useCogniteSdk: vi.fn(),
}));

// Consumed via a direct hook import; stubbed to provide default app settings without AppConfigContext.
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

describe("useAssetCardQuery", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient({ project: "p" }));
  });

  it("returns null for timeseries tag link external ids without calling retrieveAsset", async () => {
    const retrieveAsset = vi.spyOn(cdmHelpers, "retrieveAsset");

    const { result } = renderHookWithProviders(() => useAssetDetailsQuery("tag:HSK:foo", "space"), {
      mockClient: createMockCogniteClient(),
    });

    await waitFor(() => {
      expect(result.current.isSuccess).toBe(true);
    });

    expect(result.current.data).toBeNull();
    expect(retrieveAsset).not.toHaveBeenCalled();
    retrieveAsset.mockRestore();
  });

  it("returns asset from retrieveAsset", async () => {
    const asset = { externalId: "real-asset", name: "Pump" };
    const retrieveAsset = vi.spyOn(cdmHelpers, "retrieveAsset").mockResolvedValue(asset as never);

    const { result } = renderHookWithProviders(
      () => useAssetDetailsQuery("real-asset", "cdf_cdm"),
      { mockClient: createMockCogniteClient() }
    );

    await waitFor(() => {
      expect(result.current.isSuccess).toBe(true);
    });

    expect(retrieveAsset).toHaveBeenCalled();
    expect(result.current.data).toEqual(asset);
    retrieveAsset.mockRestore();
  });

  it("surfaces error when retrieveAsset rejects", async () => {
    const retrieveAsset = vi
      .spyOn(cdmHelpers, "retrieveAsset")
      .mockRejectedValue(new Error("CDF unavailable"));

    const { result } = renderHookWithProviders(
      () => useAssetDetailsQuery("real-asset", "cdf_cdm"),
      { mockClient: createMockCogniteClient() }
    );

    await waitFor(() => expect(result.current.isError).toBe(true));
    expect(String(result.current.error?.message)).toContain("CDF unavailable");
    retrieveAsset.mockRestore();
  });
});

describe("getTrendTimeDomain", () => {
  it("returns window ending at provided timestamp", () => {
    const end = 1_700_000_000_000;
    const domain = getTrendTimeDomain("1m", end);
    expect(domain.max).toBe(end);
    expect(domain.min).toBe(end - 30 * 24 * 60 * 60 * 1000);
  });
});

describe("useAssetTimeSeriesQuery", () => {
  const asset = {
    externalId: "asset-1",
    timeseries: [{ space: "cdf_cdm", externalId: "ts-1" }],
  };

  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient({ project: "p" }));
  });

  it("uses direct timeseries links from asset when present", async () => {
    const retrieveTimeSeries = vi
      .spyOn(cdmHelpers, "retrieveTimeSeries")
      .mockResolvedValue([{ externalId: "ts-1", space: "cdf_cdm" }] as never);
    const fetchAndUnwrap = vi
      .spyOn(cdfUtils, "fetchAndUnwrapInstances")
      .mockResolvedValue([] as never);

    const { result } = renderHookWithProviders(() =>
      useAssetTimeSeriesQuery("asset-1", "cdf_cdm", asset as never, true)
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(retrieveTimeSeries).toHaveBeenCalled();
    expect(fetchAndUnwrap).toHaveBeenCalled();
    expect(result.current.data).toHaveLength(1);
    retrieveTimeSeries.mockRestore();
    fetchAndUnwrap.mockRestore();
  });

  it("includes reverse-lookup results even when asset has stale direct links", async () => {
    const assetWithStaleLinks = {
      externalId: "asset-1",
      timeseries: [{ space: "cdf_cdm", externalId: "copy-stale-ts" }],
    };
    const retrieveTimeSeries = vi
      .spyOn(cdmHelpers, "retrieveTimeSeries")
      .mockResolvedValue([] as never);
    const fetchAndUnwrap = vi
      .spyOn(cdfUtils, "fetchAndUnwrapInstances")
      .mockResolvedValue([{ externalId: "PI-101", name: "PI-101", space: "cdf_cdm" }] as never);

    const { result } = renderHookWithProviders(() =>
      useAssetTimeSeriesQuery("asset-1", "sp_site_a_assets", assetWithStaleLinks as never, true)
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(retrieveTimeSeries).toHaveBeenCalled();
    expect(fetchAndUnwrap).toHaveBeenCalled();
    expect(result.current.data).toHaveLength(1);
    expect(result.current.data?.[0]?.externalId).toBe("PI-101");
    retrieveTimeSeries.mockRestore();
    fetchAndUnwrap.mockRestore();
  });

  it("reverse-lookups timeseries when asset has no direct links", async () => {
    const fetchAndUnwrap = vi
      .spyOn(cdfUtils, "fetchAndUnwrapInstances")
      .mockResolvedValue([{ externalId: "ts-2" }] as never);
    const retrieveTimeSeries = vi.spyOn(cdmHelpers, "retrieveTimeSeries");

    const { result } = renderHookWithProviders(() =>
      useAssetTimeSeriesQuery("asset-1", "cdf_cdm", { externalId: "asset-1" } as never, true)
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(fetchAndUnwrap).toHaveBeenCalled();
    expect(retrieveTimeSeries).not.toHaveBeenCalled();
    fetchAndUnwrap.mockRestore();
    retrieveTimeSeries.mockRestore();
  });

  it("deduplicates copied duplicates by externalId even when names differ", async () => {
    const fetchAndUnwrap = vi.spyOn(cdfUtils, "fetchAndUnwrapInstances").mockResolvedValue([
      { externalId: "SITE_A.L4.CO.FNNHP703", name: "SITE_A.L4.CO.FNNHP703", space: "cdf_cdm" },
      {
        externalId: "copy-SITE_A.L4.CO.FNNHP703",
        name: "copy-SITE_A.L4.CO.FNNHP703",
        space: "cdf_cdm",
      },
    ] as never);

    const { result } = renderHookWithProviders(() =>
      useAssetTimeSeriesQuery(
        "asset-1",
        "sp_site_a_assets",
        { externalId: "asset-1" } as never,
        true
      )
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data).toHaveLength(1);
    expect(result.current.data?.[0]?.externalId).toBe("SITE_A.L4.CO.FNNHP703");
    fetchAndUnwrap.mockRestore();
  });

  it("keeps two distinct linked timeseries", async () => {
    const fetchAndUnwrap = vi.spyOn(cdfUtils, "fetchAndUnwrapInstances").mockResolvedValue([
      { externalId: "PI-101", name: "PI-101", space: "cdf_cdm" },
      { externalId: "PI-102", name: "PI-102", space: "cdf_cdm" },
    ] as never);

    const { result } = renderHookWithProviders(() =>
      useAssetTimeSeriesQuery(
        "asset-1",
        "sp_site_a_assets",
        { externalId: "asset-1" } as never,
        true
      )
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data).toHaveLength(2);
    expect(result.current.data?.map((ts) => ts.externalId).sort()).toEqual(["PI-101", "PI-102"]);
    fetchAndUnwrap.mockRestore();
  });

  it("deduplicates linked timeseries that share the same display tag", async () => {
    const fetchAndUnwrap = vi.spyOn(cdfUtils, "fetchAndUnwrapInstances").mockResolvedValue([
      { externalId: "copy-PI-101", name: "PI-101", space: "cdf_cdm" },
      { externalId: "PI-101", name: "PI-101", space: "cdf_cdm" },
    ] as never);

    const { result } = renderHookWithProviders(() =>
      useAssetTimeSeriesQuery(
        "asset-1",
        "sp_site_a_assets",
        { externalId: "asset-1" } as never,
        true
      )
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data).toHaveLength(1);
    expect(result.current.data?.[0]?.externalId).toBe("PI-101");
    fetchAndUnwrap.mockRestore();
  });

  it("returns path-1 results when reverse lookup throws", async () => {
    const retrieveTimeSeries = vi
      .spyOn(cdmHelpers, "retrieveTimeSeries")
      .mockResolvedValue([{ externalId: "ts-1", space: "cdf_cdm" }] as never);
    const fetchAndUnwrap = vi
      .spyOn(cdfUtils, "fetchAndUnwrapInstances")
      .mockRejectedValue(new Error("DMS down"));

    const { result } = renderHookWithProviders(() =>
      useAssetTimeSeriesQuery("asset-1", "cdf_cdm", asset as never, true)
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data).toEqual([{ externalId: "ts-1", space: "cdf_cdm" }]);
    retrieveTimeSeries.mockRestore();
    fetchAndUnwrap.mockRestore();
  });

  it("returns empty array when reverse lookup throws and no direct links", async () => {
    const fetchAndUnwrap = vi
      .spyOn(cdfUtils, "fetchAndUnwrapInstances")
      .mockRejectedValue(new Error("DMS down"));

    const { result } = renderHookWithProviders(() =>
      useAssetTimeSeriesQuery("asset-1", "cdf_cdm", { externalId: "asset-1" } as never, true)
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data).toEqual([]);
    fetchAndUnwrap.mockRestore();
  });

  it("stays idle when assetReady is false", () => {
    const fetchAndUnwrap = vi.spyOn(cdfUtils, "fetchAndUnwrapInstances");
    const { result } = renderHookWithProviders(() =>
      useAssetTimeSeriesQuery("asset-1", "cdf_cdm", asset as never, false)
    );
    expect(result.current.fetchStatus).toBe("idle");
    fetchAndUnwrap.mockRestore();
  });
});

describe("useTimeSeriesDetailQuery", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient({ project: "p" }));
  });

  it("returns null when externalId is undefined", async () => {
    const retrieveTimeSeries = vi.spyOn(cdmHelpers, "retrieveTimeSeries");
    const { result } = renderHookWithProviders(() =>
      useTimeSeriesDetailQuery(undefined, "cdf_cdm", true)
    );
    expect(result.current.fetchStatus).toBe("idle");
    retrieveTimeSeries.mockRestore();
  });

  it("returns first retrieved timeseries row", async () => {
    const row = { externalId: "ts-1", space: "cdf_cdm" };
    vi.spyOn(cdmHelpers, "retrieveTimeSeries").mockResolvedValue([row] as never);

    const { result } = renderHookWithProviders(() =>
      useTimeSeriesDetailQuery("ts-1", "cdf_cdm", true)
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data).toEqual(row);
  });
});

describe("useTimeSeriesTrendQuery and useAssetSparklineQuery", () => {
  const series = { externalId: "ts-1", space: "cdf_cdm", isString: false } as never;

  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient({ project: "p" }));
  });

  it("fetches trend aggregates for non-string series", async () => {
    const fetchAggregated = vi
      .spyOn(timeseriesUtils, "fetchAggregatedDatapoints")
      .mockResolvedValue([] as never);

    const { result } = renderHookWithProviders(() => useTimeSeriesTrendQuery(series, "3m", true));

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(fetchAggregated).toHaveBeenCalledWith(
      expect.anything(),
      series,
      expect.objectContaining({ granularity: "1d", aggregates: ["average"] })
    );
    fetchAggregated.mockRestore();
  });

  it("skips sparkline fetch for string timeseries", () => {
    const fetchAggregated = vi.spyOn(timeseriesUtils, "fetchAggregatedDatapoints");
    const stringSeries = { externalId: "ts-s", space: "cdf_cdm", isString: true } as never;

    const { result } = renderHookWithProviders(() => useAssetSparklineQuery(stringSeries, true));

    expect(result.current.fetchStatus).toBe("idle");
    fetchAggregated.mockRestore();
  });

  it("uses 12h granularity for 1m trend period", async () => {
    const fetchAggregated = vi
      .spyOn(timeseriesUtils, "fetchAggregatedDatapoints")
      .mockResolvedValue([] as never);

    const { result } = renderHookWithProviders(() => useTimeSeriesTrendQuery(series, "1m", true));

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(fetchAggregated).toHaveBeenCalledWith(
      expect.anything(),
      series,
      expect.objectContaining({ granularity: "12h" })
    );
    fetchAggregated.mockRestore();
  });
});

describe("useAssetTimeSeriesQuery alternate link properties", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient({ project: "p" }));
  });

  it("reads timeseries links from timeSeries property alias", async () => {
    const retrieveTimeSeries = vi
      .spyOn(cdmHelpers, "retrieveTimeSeries")
      .mockResolvedValue([{ externalId: "ts-1" }] as never);
    const fetchAndUnwrap = vi
      .spyOn(cdfUtils, "fetchAndUnwrapInstances")
      .mockResolvedValue([] as never);

    const asset = {
      externalId: "asset-1",
      timeSeries: [{ space: "cdf_cdm", externalId: "ts-1" }],
    };

    const { result } = renderHookWithProviders(() =>
      useAssetTimeSeriesQuery("asset-1", "cdf_cdm", asset as never, true)
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(retrieveTimeSeries).toHaveBeenCalled();
    retrieveTimeSeries.mockRestore();
    fetchAndUnwrap.mockRestore();
  });
});

describe("useAssetDetailsQuery without view config", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient({ project: "p" }));
  });

  it("still retrieves asset using default view when config has no Asset entry", async () => {
    vi.doMock("@/contexts/AppConfigContext", () => ({
      useAppConfig: () => ({
        config: {},
        application: {},
        accessControl: { superuserGroupIds: [], editorGroupIds: [] },
        isLoading: false,
        canEdit: false,
        setConfig: vi.fn(),
        setAccessControl: vi.fn(),
      }),
    }));

    const retrieveAsset = vi
      .spyOn(cdmHelpers, "retrieveAsset")
      .mockResolvedValue({ externalId: "asset-1", name: "Pump" } as never);

    const { result } = renderHookWithProviders(() => useAssetDetailsQuery("asset-1", "cdf_cdm"), {
      mockClient: createMockCogniteClient(),
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(retrieveAsset).toHaveBeenCalled();
    retrieveAsset.mockRestore();
  });

  it("stays idle when externalId is empty", () => {
    const retrieveAsset = vi.spyOn(cdmHelpers, "retrieveAsset");
    const { result } = renderHookWithProviders(() => useAssetDetailsQuery("", "cdf_cdm"), {
      mockClient: createMockCogniteClient(),
    });
    expect(result.current.fetchStatus).toBe("idle");
    expect(retrieveAsset).not.toHaveBeenCalled();
    retrieveAsset.mockRestore();
  });
});
