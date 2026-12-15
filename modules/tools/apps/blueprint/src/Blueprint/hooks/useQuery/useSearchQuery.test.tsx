import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import * as cdmHelpers from "@/utils/cdf/cdm-helpers";
import * as appSdk from "@cognite/app-sdk/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { useSearchQuery } from "./useSearchQuery";

/** This project marks duplicate time series copies with `copy-` (`customerConfig.hiddenTimeSeriesPrefixes`). */
vi.mock("@/config/customerSettings", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/config/customerSettings")>()),
  getHiddenTimeSeriesPrefixes: () => ["copy-"],
}));

// Consumed via direct hook import; stubbed so test controls the Cognite client instance.
vi.mock("@cognite/app-sdk/react", () => ({
  useCogniteSdk: vi.fn(),
}));

// Consumed via a direct hook import; mocking it avoids building the full provider tree for this test.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({
    config: getAppSettingsFromNode(),
    application: {},
    accessControl: { superuserGroupIds: [], editorGroupIds: [] },
    isLoading: false,
    canEdit: false,
    setConfig: vi.fn(),
    setAccessControl: vi.fn(),
  }),
}));

// Consumed via direct hook import; stubbed to isolate query hook from external configuration.
vi.mock("../useConfig", () => ({
  default: vi.fn(),
}));

describe("useSearchQuery", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient({ project: "proj" }));
  });

  function wrapper(qc: QueryClient) {
    return function W({ children }: { children: ReactNode }) {
      return <QueryClientProvider client={qc}>{children}</QueryClientProvider>;
    };
  }

  it("does not call search helpers when query is empty", async () => {
    const searchFiles = vi.spyOn(cdmHelpers, "searchFiles");
    const searchAssets = vi.spyOn(cdmHelpers, "searchAssets");
    const searchTimeSeries = vi.spyOn(cdmHelpers, "searchTimeSeries");

    const qc = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });

    const { result } = renderHook(() => useSearchQuery("   "), {
      wrapper: wrapper(qc),
    });

    await waitFor(() => {
      expect(result.current.isFetching).toBe(false);
    });

    expect(searchFiles).not.toHaveBeenCalled();
    expect(searchAssets).not.toHaveBeenCalled();
    expect(searchTimeSeries).not.toHaveBeenCalled();
    expect(result.current.fetchStatus).toBe("idle");

    searchFiles.mockRestore();
    searchAssets.mockRestore();
    searchTimeSeries.mockRestore();
  });

  it("maps searchFiles and searchAssets results", async () => {
    const searchFiles = vi.spyOn(cdmHelpers, "searchFiles").mockResolvedValue([
      {
        id: 1,
        externalId: "f1",
        space: "fs",
        name: "doc.pdf",
        uploadedTime: Date.now(),
        isUploaded: true,
      },
    ] as never);

    const searchAssets = vi.spyOn(cdmHelpers, "searchAssets").mockResolvedValue([
      {
        externalId: "a1",
        space: "as",
        name: "Pump",
      },
    ] as never);

    const searchTimeSeries = vi.spyOn(cdmHelpers, "searchTimeSeries").mockResolvedValue([
      {
        externalId: "ts1",
        space: "ts",
        name: "Temperature",
      },
    ] as never);

    vi.spyOn(cdmHelpers, "cdmAssetToLegacy").mockReturnValue({
      id: 42,
      externalId: "a1",
      name: "Pump",
    } as never);

    vi.spyOn(cdmHelpers, "cdmTimeSeriesToLegacy").mockReturnValue({
      id: 7,
      externalId: "ts1",
      name: "Temperature",
    } as never);

    const qc = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });

    const { result } = renderHook(() => useSearchQuery("pump"), {
      wrapper: wrapper(qc),
    });

    await waitFor(() => {
      expect(result.current.isSuccess).toBe(true);
    });

    expect(searchFiles).toHaveBeenCalled();
    expect(searchAssets).toHaveBeenCalled();
    expect(searchTimeSeries).toHaveBeenCalled();
    expect(result.current.data?.assets?.[0]?.externalId).toBe("a1");
    expect(result.current.data?.files?.[0]?.externalId).toBe("f1");
    expect(result.current.data?.timeseries?.[0]?.externalId).toBe("ts1");

    searchFiles.mockRestore();
    searchAssets.mockRestore();
    searchTimeSeries.mockRestore();
  });

  it("deduplicates copied duplicates from timeseries search results", async () => {
    const searchFiles = vi.spyOn(cdmHelpers, "searchFiles").mockResolvedValue([] as never);
    const searchAssets = vi.spyOn(cdmHelpers, "searchAssets").mockResolvedValue([] as never);
    const searchTimeSeries = vi.spyOn(cdmHelpers, "searchTimeSeries").mockResolvedValue([
      { externalId: "copy-PI-101", space: "cdf_cdm", name: "PI-101" },
      { externalId: "PI-101", space: "cdf_cdm", name: "PI-101" },
    ] as never);

    vi.spyOn(cdmHelpers, "cdmTimeSeriesToLegacy").mockImplementation(
      (instance) =>
        ({
          id: 0,
          externalId: (instance as { externalId: string }).externalId,
          name: (instance as { name?: string }).name,
        }) as never
    );

    const qc = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });

    const { result } = renderHook(() => useSearchQuery("PI-101"), {
      wrapper: wrapper(qc),
    });

    await waitFor(() => {
      expect(result.current.isSuccess).toBe(true);
    });

    expect(result.current.data?.timeseries).toHaveLength(1);
    expect(result.current.data?.timeseries?.[0]?.externalId).toBe("PI-101");

    searchFiles.mockRestore();
    searchAssets.mockRestore();
    searchTimeSeries.mockRestore();
  });

  it("surfaces error when searchFiles rejects", async () => {
    const searchFiles = vi
      .spyOn(cdmHelpers, "searchFiles")
      .mockRejectedValue(new Error("files down"));
    vi.spyOn(cdmHelpers, "searchAssets").mockResolvedValue([] as never);
    vi.spyOn(cdmHelpers, "searchTimeSeries").mockResolvedValue([] as never);

    const qc = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });

    const { result } = renderHook(() => useSearchQuery("pump"), {
      wrapper: wrapper(qc),
    });

    await waitFor(() => expect(result.current.isError).toBe(true));
    expect(String(result.current.error?.message)).toContain("files down");

    searchFiles.mockRestore();
  });

  it("returns empty results when SDK client is unavailable", async () => {
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(undefined as never);
    const qc = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });

    const { result } = renderHook(() => useSearchQuery("pump"), {
      wrapper: wrapper(qc),
    });

    await waitFor(() => expect(result.current.fetchStatus).toBe("idle"));
    expect(result.current.data).toBeUndefined();
  });

  it("maps file category and object source into legacy FileInfo", async () => {
    vi.spyOn(cdmHelpers, "searchFiles").mockResolvedValue([
      {
        id: 9,
        externalId: "f-cat",
        space: "fs",
        name: "report.pdf",
        category: "diagram",
        source: { externalId: "src-1" },
        uploadedTime: Date.now(),
        isUploaded: true,
        assets: [{ externalId: "a1", space: "as" }],
      },
    ] as never);
    vi.spyOn(cdmHelpers, "searchAssets").mockResolvedValue([] as never);
    vi.spyOn(cdmHelpers, "searchTimeSeries").mockResolvedValue([] as never);

    const qc = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });

    const { result } = renderHook(() => useSearchQuery("report"), {
      wrapper: wrapper(qc),
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    const file = result.current.data?.files?.[0];
    expect(file?.metadata?.category).toBeTruthy();
    expect(file?.source).toBe("src-1");
    expect(file?.assetIds).toEqual([0]);
  });

  it("excludes non-PDF files from search results", async () => {
    vi.spyOn(cdmHelpers, "searchFiles").mockResolvedValue([
      {
        id: 1,
        externalId: "f-pdf",
        space: "fs",
        name: "diagram.pdf",
        mimeType: "application/pdf",
        uploadedTime: Date.now(),
        isUploaded: true,
      },
      {
        id: 2,
        externalId: "f-xlsx",
        space: "fs",
        name: "spreadsheet.xlsx",
        mimeType: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        uploadedTime: Date.now(),
        isUploaded: true,
      },
    ] as never);
    vi.spyOn(cdmHelpers, "searchAssets").mockResolvedValue([] as never);
    vi.spyOn(cdmHelpers, "searchTimeSeries").mockResolvedValue([] as never);

    const qc = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });

    const { result } = renderHook(() => useSearchQuery("sheet"), {
      wrapper: wrapper(qc),
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data?.files).toHaveLength(1);
    expect(result.current.data?.files?.[0]?.externalId).toBe("f-pdf");
  });
});
