import {
  TEST_ASSET_EXTERNAL_ID,
  TEST_ASSET_VIEW,
  TEST_FILE_SPACE,
  TEST_INSTANCE_SPACE,
  TEST_VIEW_SPACE,
} from "@/__test-utils__/genericDmFixtures";
import {
  clearAnnotationFetchCache,
  clearFileDataCache,
  getAnnotationsFromCDF,
  getFileFromCDF,
  resetFileDataCacheMaxBytesForTesting,
  setFileDataCacheMaxBytesForTesting,
  withAnnotationFetchLock,
} from "@/ornate/shapes/file-url/cdf";
import type { OrnateFileURLConfig } from "@/ornate/shapes/file-url/file-url";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";

const FILE_VIEW = { space: "cdf_cdm", externalId: "CogniteFile", version: "v1" };
const ASSET_VIEW = TEST_ASSET_VIEW;
const TS_VIEW = { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" };

const DIAGRAM_VIEWS = {
  assetView: ASSET_VIEW,
  timeSeriesView: TS_VIEW,
  fileView: FILE_VIEW,
};

function baseConfig(over: Partial<OrnateFileURLConfig> = {}): OrnateFileURLConfig {
  return {
    type: "FILE_URL",
    id: "f-shape",
    getURLFunc: vi.fn().mockResolvedValue(""),
    ...over,
  } as OrnateFileURLConfig;
}

describe("getFileFromCDF", () => {
  it("returns about:blank when fileReference is missing", async () => {
    const sdk = { files: { getDownloadUrls: vi.fn() } } as unknown as CogniteClient;
    const url = await getFileFromCDF(sdk)(baseConfig({ fileReference: undefined }));
    expect(url).toBe("about:blank");
    expect(sdk.files.getDownloadUrls).not.toHaveBeenCalled();
  });

  it("throws when file reference lacks space", async () => {
    const sdk = {
      files: {
        getDownloadUrls: vi.fn().mockResolvedValue([{ downloadUrl: "https://x" }]),
      },
    } as unknown as CogniteClient;

    await expect(
      getFileFromCDF(sdk)(
        baseConfig({
          fileReference: { externalId: "ext", space: "", view: FILE_VIEW },
        })
      )
    ).rejects.toThrow(/space and externalId/);
  });

  it("returns file bytes on success", async () => {
    const fileBytes = new Uint8Array([0x25, 0x50, 0x44, 0x46]).buffer;
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: true,
        arrayBuffer: async () => fileBytes,
      })
    );

    const sdk = {
      files: {
        getDownloadUrls: vi.fn().mockResolvedValue([{ downloadUrl: "https://cdf/file.bin" }]),
      },
    } as unknown as CogniteClient;

    const data = await getFileFromCDF(sdk)(
      baseConfig({
        fileReference: { space: "sp", externalId: "doc-1", view: FILE_VIEW },
      })
    );

    expect(data).toBeInstanceOf(ArrayBuffer);
    expect(new Uint8Array(data as ArrayBuffer)).toEqual(new Uint8Array(fileBytes));
    expect(sdk.files.getDownloadUrls).toHaveBeenCalledWith([
      { instanceId: { space: "sp", externalId: "doc-1" } },
    ]);
    expect(fetch).toHaveBeenCalledWith("https://cdf/file.bin");

    vi.unstubAllGlobals();
  });

  it("throws when download fetch fails", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: false,
        status: 500,
        statusText: "Server Error",
      })
    );

    const sdk = {
      files: {
        getDownloadUrls: vi.fn().mockResolvedValue([{ downloadUrl: "https://cdf/fail.bin" }]),
      },
    } as unknown as CogniteClient;

    await expect(
      getFileFromCDF(sdk)(
        baseConfig({
          fileReference: { space: "sp-fail", externalId: "doc-fail-unique", view: FILE_VIEW },
        })
      )
    ).rejects.toThrow(/Failed to fetch file/i);

    vi.unstubAllGlobals();
  });
});

describe("getAnnotationsFromCDF", () => {
  beforeEach(() => {
    clearAnnotationFetchCache();
  });
  it("lists CogniteDiagramAnnotation edges by file startNode across file and cdf_cdm spaces", async () => {
    const listMock = vi.fn().mockResolvedValue({ items: [], nextCursor: undefined });
    const sdk = {
      instances: { list: listMock, retrieve: vi.fn().mockResolvedValue({ items: [] }) },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 99 }]) },
    } as unknown as CogniteClient;

    await getAnnotationsFromCDF(sdk)(
      baseConfig({
        fileReference: { space: "customer-sp", externalId: "doc-1", view: FILE_VIEW },
      })
    );

    expect(listMock).toHaveBeenCalledWith(
      expect.objectContaining({
        instanceType: "edge",
        filter: {
          or: [
            {
              equals: {
                property: ["edge", "startNode"],
                value: { space: "customer-sp", externalId: "doc-1" },
              },
            },
            {
              equals: {
                property: ["edge", "startNode"],
                value: { space: "cdf_cdm", externalId: "doc-1" },
              },
            },
          ],
        },
        sources: [
          {
            source: {
              type: "view",
              space: "cdf_cdm",
              externalId: "CogniteDiagramAnnotation",
              version: "v1",
            },
          },
        ],
      })
    );
    expect(listMock.mock.calls[0]?.[0]).not.toHaveProperty("space");
  });

  it("uses a single equals filter when file is already in cdf_cdm", async () => {
    const listMock = vi.fn().mockResolvedValue({ items: [], nextCursor: undefined });
    const sdk = {
      instances: { list: listMock, retrieve: vi.fn().mockResolvedValue({ items: [] }) },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 99 }]) },
    } as unknown as CogniteClient;

    await getAnnotationsFromCDF(sdk)(
      baseConfig({
        fileReference: { space: "cdf_cdm", externalId: "doc-1", view: FILE_VIEW },
      })
    );

    expect(listMock).toHaveBeenCalledWith(
      expect.objectContaining({
        filter: {
          equals: {
            property: ["edge", "startNode"],
            value: { space: "cdf_cdm", externalId: "doc-1" },
          },
        },
      })
    );
  });

  it("returns DMS asset annotations from membership resolve", async () => {
    const dmsEdge = {
      externalId: "ann-asset-1",
      space: "cdf_cdm",
      endNode: { space: TEST_VIEW_SPACE, externalId: "pump-1" },
      properties: {
        cdf_cdm: {
          "CogniteDiagramAnnotation/v1": {
            startNodeXMin: 0.1,
            startNodeYMin: 0.2,
            startNodeXMax: 0.3,
            startNodeYMax: 0.4,
            startNodePageNumber: 1,
          },
        },
      },
    };

    const retrieveMock = vi
      .fn()
      .mockImplementation(
        ({ sources }: { sources?: Array<{ source?: { externalId?: string } }> }) => {
          const viewExternalId = sources?.[0]?.source?.externalId;
          if (viewExternalId === TEST_ASSET_VIEW.externalId) {
            return Promise.resolve({
              items: [
                {
                  space: TEST_VIEW_SPACE,
                  externalId: "pump-1",
                  properties: {
                    [TEST_VIEW_SPACE]: { [`${TEST_ASSET_VIEW.externalId}/v1`]: { name: "Pump" } },
                  },
                },
              ],
            });
          }
          return Promise.resolve({ items: [] });
        }
      );

    const sdk = {
      instances: {
        list: vi.fn().mockResolvedValue({ items: [dmsEdge], nextCursor: undefined }),
        retrieve: retrieveMock,
      },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 99 }]) },
    } as unknown as CogniteClient;

    const result = await getAnnotationsFromCDF(
      sdk,
      DIAGRAM_VIEWS
    )(
      baseConfig({
        fileReference: { space: "customer-sp", externalId: "doc-1", view: FILE_VIEW },
      })
    );

    expect(result).toHaveLength(1);
    expect(result[0].source).toBe("dms");
    expect(result[0].metadata.assetExternalId).toBe("pump-1");
  });

  it("classifies diagrams.AssetLink edges as assets even when membership lookup is empty", async () => {
    const dmsEdge = {
      externalId: "ann-asset-suggested",
      space: TEST_INSTANCE_SPACE,
      type: { space: "cdf_cdm", externalId: "diagrams.AssetLink" },
      endNode: { space: TEST_INSTANCE_SPACE, externalId: TEST_ASSET_EXTERNAL_ID },
      properties: {
        cdf_cdm: {
          "CogniteDiagramAnnotation/v1": {
            status: "Suggested",
            startNodeText: "UT-2012-U",
            startNodeXMin: 0.1,
            startNodeYMin: 0.2,
            startNodeXMax: 0.3,
            startNodeYMax: 0.4,
            startNodePageNumber: 1,
          },
        },
      },
    };

    const sdk = {
      instances: {
        list: vi.fn().mockResolvedValue({ items: [dmsEdge], nextCursor: undefined }),
        retrieve: vi.fn().mockResolvedValue({ items: [] }),
      },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 99 }]) },
    } as unknown as CogniteClient;

    const result = await getAnnotationsFromCDF(
      sdk,
      DIAGRAM_VIEWS
    )(
      baseConfig({
        fileReference: { space: TEST_FILE_SPACE, externalId: "doc-1", view: FILE_VIEW },
      })
    );

    expect(result).toHaveLength(1);
    expect(result[0].resourceType).toBe("Asset");
    expect(result[0].metadata.status).toBe("Suggested");
    expect(result[0].metadata.assetExternalId).toBe(TEST_ASSET_EXTERNAL_ID);
    expect(result[0].metadata.assetSpace).toBe(TEST_INSTANCE_SPACE);
  });

  it("returns empty when DMS has only file-link edges (file links filtered from diagram display)", async () => {
    const dmsFileLinkEdge = {
      externalId: "ann-file-1",
      space: "cdf_cdm",
      endNode: { space: "customer-sp", externalId: "linked-doc" },
      properties: {
        cdf_cdm: {
          "CogniteDiagramAnnotation/v1": {
            startNodeXMin: 0.5,
            startNodeYMin: 0.5,
            startNodeXMax: 0.6,
            startNodeYMax: 0.6,
            startNodePageNumber: 2,
          },
        },
      },
    };

    const sdk = {
      instances: {
        list: vi.fn().mockResolvedValue({ items: [dmsFileLinkEdge], nextCursor: undefined }),
        retrieve: vi
          .fn()
          .mockImplementation(
            ({ sources }: { sources?: Array<{ source?: { externalId?: string } }> }) => {
              const viewExternalId = sources?.[0]?.source?.externalId;
              if (viewExternalId === FILE_VIEW.externalId) {
                return Promise.resolve({
                  items: [
                    {
                      space: "customer-sp",
                      externalId: "linked-doc",
                      properties: {
                        cdf_cdm: { "CogniteFile/v1": { name: "Linked doc" } },
                      },
                    },
                  ],
                });
              }
              return Promise.resolve({ items: [] });
            }
          ),
      },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 42 }]) },
    } as unknown as CogniteClient;

    const result = await getAnnotationsFromCDF(
      sdk,
      DIAGRAM_VIEWS
    )(
      baseConfig({
        fileReference: { space: "customer-sp", externalId: "doc-1", view: FILE_VIEW },
      })
    );

    expect(result).toHaveLength(0);
  });

  it("dedupes concurrent fetches for the same file reference", async () => {
    const listMock = vi.fn().mockResolvedValue({ items: [], nextCursor: undefined });
    const sdk = {
      instances: { list: listMock, retrieve: vi.fn().mockResolvedValue({ items: [] }) },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 99 }]) },
    } as unknown as CogniteClient;

    const fetcher = getAnnotationsFromCDF(sdk);
    const configA = baseConfig({
      id: "shape-a",
      fileReference: { space: "customer-sp", externalId: "doc-1", view: FILE_VIEW },
    });
    const configB = baseConfig({
      id: "shape-b",
      fileReference: { space: "customer-sp", externalId: "doc-1", view: FILE_VIEW },
    });

    await Promise.all([fetcher(configA), fetcher(configB)]);

    expect(listMock).toHaveBeenCalledTimes(1);
  });

  it("returns empty array when instances.list fails", async () => {
    const sdk = {
      instances: {
        list: vi.fn().mockRejectedValue(new Error("DMS list failed")),
        retrieve: vi.fn(),
      },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 99 }]) },
    } as unknown as CogniteClient;

    const result = await getAnnotationsFromCDF(sdk)(
      baseConfig({
        fileReference: { space: "customer-sp-err", externalId: "doc-err-unique", view: FILE_VIEW },
      })
    );

    expect(result).toEqual([]);
  });
});

describe("withAnnotationFetchLock", () => {
  it("runs the provided function and returns its result", async () => {
    const result = await withAnnotationFetchLock(async () => "locked");
    expect(result).toBe("locked");
    expect(withAnnotationFetchLock).toBeDefined();
  });

  it("serializes concurrent annotation fetches", async () => {
    const order: number[] = [];
    const first = withAnnotationFetchLock(async () => {
      order.push(1);
      await new Promise((r) => setTimeout(r, 30));
      order.push(2);
      return "first";
    });
    const second = withAnnotationFetchLock(async () => {
      order.push(3);
      return "second";
    });
    expect(await first).toBe("first");
    expect(await second).toBe("second");
    expect(order).toEqual([1, 2, 3]);
  });
});

describe("getFileFromCDF error paths", () => {
  beforeEach(() => {
    vi.unstubAllGlobals();
  });

  it("throws user-friendly message when file not found (400)", async () => {
    const sdk = {
      files: {
        getDownloadUrls: vi.fn().mockRejectedValue({ code: 400 }),
      },
    } as unknown as CogniteClient;

    await expect(
      getFileFromCDF(sdk)(
        baseConfig({
          fileReference: { space: "sp-missing", externalId: "doc-missing-unique", view: FILE_VIEW },
        })
      )
    ).rejects.toThrow(/File content not available/i);
  });

  it("throws permission denied on 403", async () => {
    const sdk = {
      files: {
        getDownloadUrls: vi.fn().mockRejectedValue({ code: 403 }),
      },
    } as unknown as CogniteClient;

    await expect(
      getFileFromCDF(sdk)(
        baseConfig({
          fileReference: { space: "sp-denied", externalId: "doc-denied-unique", view: FILE_VIEW },
        })
      )
    ).rejects.toThrow(/Permission denied/i);
  });

  it("throws when file reference lacks externalId", async () => {
    const sdk = { files: { getDownloadUrls: vi.fn() } } as unknown as CogniteClient;
    await expect(
      getFileFromCDF(sdk)(
        baseConfig({
          fileReference: { space: "sp", externalId: "", view: FILE_VIEW },
        })
      )
    ).rejects.toThrow(/space and externalId/i);
  });

  it("reuses cached file bytes on second fetch", async () => {
    const fileBytes = new Uint8Array([1, 2, 3]).buffer;
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: true,
        arrayBuffer: async () => fileBytes,
      })
    );
    const getDownloadUrls = vi.fn().mockResolvedValue([{ downloadUrl: "https://cdf/cached.bin" }]);
    const sdk = { files: { getDownloadUrls } } as unknown as CogniteClient;
    const config = baseConfig({
      fileReference: { space: "sp-cache", externalId: "doc-cache-unique", view: FILE_VIEW },
    });
    const fetcher = getFileFromCDF(sdk);
    await fetcher(config);
    await fetcher(config);
    expect(getDownloadUrls).toHaveBeenCalledTimes(1);
    vi.unstubAllGlobals();
  });

  it("throws when download URL response is missing downloadUrl", async () => {
    vi.useFakeTimers();
    const sdk = {
      files: {
        getDownloadUrls: vi.fn().mockResolvedValue([{}]),
      },
    } as unknown as CogniteClient;

    const promise = getFileFromCDF(sdk)(
      baseConfig({
        fileReference: { space: "sp-nourl", externalId: "doc-nourl-unique", view: FILE_VIEW },
      })
    );
    const assertion = expect(promise).rejects.toThrow(/cannot be downloaded/i);
    await vi.runAllTimersAsync();
    await assertion;
    vi.useRealTimers();
  });

  it("throws generic error for unexpected download failures", async () => {
    vi.useFakeTimers();
    const sdk = {
      files: {
        getDownloadUrls: vi.fn().mockRejectedValue(new Error("network down")),
      },
    } as unknown as CogniteClient;

    const promise = getFileFromCDF(sdk)(
      baseConfig({
        fileReference: { space: "sp-generic", externalId: "doc-generic-unique", view: FILE_VIEW },
      })
    );
    const assertion = expect(promise).rejects.toThrow(/Unable to load file/i);
    await vi.runAllTimersAsync();
    await assertion;
    vi.useRealTimers();
  });

  it("reuses signed URL cache and dedupes concurrent file downloads", async () => {
    const fileBytes = new Uint8Array([9, 8, 7]).buffer;
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: true,
        arrayBuffer: async () => fileBytes,
      })
    );
    const getDownloadUrls = vi.fn().mockResolvedValue([{ downloadUrl: "https://cdf/shared.bin" }]);
    const sdk = { files: { getDownloadUrls } } as unknown as CogniteClient;
    const config = baseConfig({
      fileReference: { space: "sp-inflight", externalId: "doc-inflight-unique", view: FILE_VIEW },
    });
    const fetcher = getFileFromCDF(sdk);
    const [first, second] = await Promise.all([fetcher(config), fetcher(config)]);
    expect(first).toBeInstanceOf(ArrayBuffer);
    expect(second).toBeInstanceOf(ArrayBuffer);
    expect(getDownloadUrls).toHaveBeenCalledTimes(1);
    expect(fetch).toHaveBeenCalledTimes(1);
    vi.unstubAllGlobals();
  });

  it("enforces byte LRU size bound while signed URL still expires after TTL", async () => {
    vi.useFakeTimers();
    clearFileDataCache();
    setFileDataCacheMaxBytesForTesting(500);

    const doc1Bytes = new Uint8Array(300).fill(1).buffer;
    const doc2Bytes = new Uint8Array(300).fill(2).buffer;

    const mockFetch = vi.fn().mockImplementation(async (url: string) => {
      if (url.includes("doc1")) {
        return { ok: true, arrayBuffer: async () => doc1Bytes };
      }
      return { ok: true, arrayBuffer: async () => doc2Bytes };
    });
    vi.stubGlobal("fetch", mockFetch);

    const getDownloadUrls = vi
      .fn()
      .mockImplementation(async (items: { instanceId?: { externalId: string } }[]) => {
        const id = items[0]?.instanceId?.externalId ?? "doc";
        return [{ downloadUrl: `https://cdf/${id}.bin` }];
      });
    const sdk = { files: { getDownloadUrls } } as never as CogniteClient;

    const cfg1 = baseConfig({
      fileReference: { space: "sp", externalId: "doc1", view: FILE_VIEW },
    });
    const cfg2 = baseConfig({
      fileReference: { space: "sp", externalId: "doc2", view: FILE_VIEW },
    });

    const fetcher = getFileFromCDF(sdk);

    // 1. Fetch doc1 (300 bytes) -> cached in byte cache
    await fetcher(cfg1);
    expect(getDownloadUrls).toHaveBeenCalledTimes(1);
    expect(mockFetch).toHaveBeenCalledTimes(1);

    // 2. Fetch doc1 again immediately -> byte hit, neither getDownloadUrls nor fetch called
    await fetcher(cfg1);
    expect(getDownloadUrls).toHaveBeenCalledTimes(1);
    expect(mockFetch).toHaveBeenCalledTimes(1);

    // 3. Fetch doc2 (300 bytes) -> 300 + 300 > 500 => doc1 is evicted from byte LRU
    await fetcher(cfg2);
    expect(getDownloadUrls).toHaveBeenCalledTimes(2);
    expect(mockFetch).toHaveBeenCalledTimes(2);

    // 4. Fetch doc1 again within 4 minutes:
    // doc1 is evicted from byte cache, BUT signed URL is still valid (< 4 min).
    // So getDownloadUrls is NOT called, only fetch is called again.
    await fetcher(cfg1);
    expect(getDownloadUrls).toHaveBeenCalledTimes(2);
    expect(mockFetch).toHaveBeenCalledTimes(3);

    // 5. Advance time by 4 minutes + 1 second -> signed URLs expire
    vi.advanceTimersByTime(4 * 60 * 1000 + 1000);

    // Fetch doc2 (which was evicted when doc1 was re-inserted above):
    // Both byte cache missed and signed URL expired -> calls getDownloadUrls AND fetch!
    await fetcher(cfg2);
    expect(getDownloadUrls).toHaveBeenCalledTimes(3);
    expect(mockFetch).toHaveBeenCalledTimes(4);

    resetFileDataCacheMaxBytesForTesting();
    clearFileDataCache();
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("does not cache a file larger than the byte bound and keeps the files already cached", async () => {
    clearFileDataCache();
    setFileDataCacheMaxBytesForTesting(500);

    const smallBytes = new Uint8Array(100).buffer;
    const hugeBytes = new Uint8Array(600).buffer;
    const mockFetch = vi.fn().mockImplementation(async (url: string) => ({
      ok: true,
      arrayBuffer: async () => (url.includes("huge") ? hugeBytes : smallBytes),
    }));
    vi.stubGlobal("fetch", mockFetch);
    const getDownloadUrls = vi
      .fn()
      .mockImplementation(async (items: { instanceId?: { externalId: string } }[]) => [
        { downloadUrl: `https://cdf/${items[0]?.instanceId?.externalId}.bin` },
      ]);
    const sdk = { files: { getDownloadUrls } } as never as CogniteClient;
    const fetcher = getFileFromCDF(sdk);
    const small = baseConfig({
      fileReference: { space: "sp", externalId: "small", view: FILE_VIEW },
    });
    const huge = baseConfig({
      fileReference: { space: "sp", externalId: "huge", view: FILE_VIEW },
    });

    try {
      await fetcher(small);
      await fetcher(huge);
      await fetcher(huge);
      expect(mockFetch).toHaveBeenCalledTimes(3);

      await fetcher(small);
      expect(mockFetch).toHaveBeenCalledTimes(3);
      expect(getDownloadUrls).toHaveBeenCalledTimes(2);
    } finally {
      resetFileDataCacheMaxBytesForTesting();
      clearFileDataCache();
      vi.unstubAllGlobals();
    }
  });
});

describe("getAnnotationsFromCDF timeseries and validation", () => {
  beforeEach(() => {
    clearAnnotationFetchCache();
  });

  it("throws when fileReference is missing", async () => {
    const sdk = { instances: { list: vi.fn() } } as unknown as CogniteClient;
    await expect(
      getAnnotationsFromCDF(sdk)(baseConfig({ fileReference: undefined }))
    ).rejects.toThrow(/no CDF file reference/i);
  });

  it("throws when file reference lacks space", async () => {
    const sdk = { instances: { list: vi.fn() } } as unknown as CogniteClient;
    await expect(
      getAnnotationsFromCDF(sdk)(
        baseConfig({
          fileReference: { externalId: "doc-1", space: "", view: FILE_VIEW },
        })
      )
    ).rejects.toThrow(/space and externalId/i);
  });

  it("returns cached annotations with shape-specific ids on second call", async () => {
    const dmsEdge = {
      externalId: "ann-asset-cache",
      space: TEST_INSTANCE_SPACE,
      type: { space: "cdf_cdm", externalId: "diagrams.AssetLink" },
      endNode: { space: TEST_INSTANCE_SPACE, externalId: TEST_ASSET_EXTERNAL_ID },
      properties: {
        cdf_cdm: {
          "CogniteDiagramAnnotation/v1": {
            startNodeXMin: 0.1,
            startNodeYMin: 0.2,
            startNodeXMax: 0.3,
            startNodeYMax: 0.4,
            startNodePageNumber: 1,
          },
        },
      },
    };
    const listMock = vi.fn().mockResolvedValue({ items: [dmsEdge], nextCursor: undefined });
    const sdk = {
      instances: { list: listMock, retrieve: vi.fn().mockResolvedValue({ items: [] }) },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 99 }]) },
    } as unknown as CogniteClient;
    const fetcher = getAnnotationsFromCDF(sdk, DIAGRAM_VIEWS);
    const ref = { space: TEST_FILE_SPACE, externalId: "doc-cache-ann", view: FILE_VIEW };
    const first = await fetcher(baseConfig({ id: "shape-a", fileReference: ref }));
    const second = await fetcher(baseConfig({ id: "shape-b", fileReference: ref }));
    expect(listMock).toHaveBeenCalledTimes(1);
    expect(first[0]?.id).toContain("shape-a");
    expect(second[0]?.id).toContain("shape-b");
  });

  it("accepts stale annotations up to 30 minutes old and refreshes in background", async () => {
    vi.useFakeTimers();
    clearAnnotationFetchCache();

    try {
      const dmsEdge1 = {
        externalId: "ann-stale-1",
        space: TEST_INSTANCE_SPACE,
        type: { space: "cdf_cdm", externalId: "diagrams.AssetLink" },
        endNode: { space: TEST_INSTANCE_SPACE, externalId: TEST_ASSET_EXTERNAL_ID },
        properties: {
          cdf_cdm: {
            "CogniteDiagramAnnotation/v1": {
              startNodeXMin: 0.1,
              startNodeYMin: 0.2,
              startNodeXMax: 0.3,
              startNodeYMax: 0.4,
              startNodePageNumber: 1,
            },
          },
        },
      };
      const dmsEdge2 = {
        externalId: "ann-stale-2",
        space: TEST_INSTANCE_SPACE,
        type: { space: "cdf_cdm", externalId: "diagrams.AssetLink" },
        endNode: { space: TEST_INSTANCE_SPACE, externalId: TEST_ASSET_EXTERNAL_ID },
        properties: {
          cdf_cdm: {
            "CogniteDiagramAnnotation/v1": {
              startNodeXMin: 0.5,
              startNodeYMin: 0.5,
              startNodeXMax: 0.6,
              startNodeYMax: 0.6,
              startNodePageNumber: 1,
            },
          },
        },
      };

      let currentEdges = [dmsEdge1];
      const listMock = vi.fn().mockImplementation(async () => ({
        items: currentEdges,
        nextCursor: undefined,
      }));
      const sdk = {
        instances: { list: listMock, retrieve: vi.fn().mockResolvedValue({ items: [] }) },
        files: { retrieve: vi.fn().mockResolvedValue([{ id: 99 }]) },
      } as never as CogniteClient;

      const fetcher = getAnnotationsFromCDF(sdk, DIAGRAM_VIEWS);
      const ref = { space: TEST_FILE_SPACE, externalId: "doc-stale-ann", view: FILE_VIEW };

      // 1. Initial fetch at T=0
      const initial = await fetcher(baseConfig({ id: "shape-1", fileReference: ref }));
      expect(listMock).toHaveBeenCalledTimes(1);
      expect(initial).toHaveLength(1);
      expect(initial[0].id).toContain("shape-1-ann-stale-1");

      // 2. Advance time past standard 5 min TTL (e.g. 15 minutes)
      vi.advanceTimersByTime(15 * 60 * 1000);

      // Update backend to return 2 annotations on next query
      currentEdges = [dmsEdge1, dmsEdge2];

      // 3. Stale fetch returns cached entry immediately
      const staleResult = await fetcher(
        baseConfig({
          id: "shape-2",
          fileReference: ref,
          acceptStaleAnnotations: true,
        })
      );
      expect(staleResult).toHaveLength(1);
      expect(staleResult[0].id).toContain("shape-2-ann-stale-1");

      // Background refresh is triggered asynchronously
      await vi.waitFor(() => expect(listMock).toHaveBeenCalledTimes(2));

      // 4. Next fetch returns the refreshed 2 annotations
      const freshResult = await fetcher(
        baseConfig({
          id: "shape-3",
          fileReference: ref,
        })
      );
      expect(freshResult).toHaveLength(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it("throws when download URL fetch fails", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: false,
        status: 500,
        statusText: "Server Error",
      })
    );
    const sdk = {
      files: {
        getDownloadUrls: vi.fn().mockResolvedValue([{ downloadUrl: "https://cdf/bad.bin" }]),
      },
    } as unknown as CogniteClient;

    await expect(
      getFileFromCDF(sdk)(
        baseConfig({
          fileReference: { space: "sp-err", externalId: "doc-err-unique", view: FILE_VIEW },
        })
      )
    ).rejects.toThrow(/Failed to fetch file/i);
    vi.unstubAllGlobals();
  });

  it("getAnnotationsFromCDF throws when file reference lacks externalId", async () => {
    const sdk = { instances: { list: vi.fn() } } as unknown as CogniteClient;
    await expect(
      getAnnotationsFromCDF(sdk)(
        baseConfig({
          fileReference: { space: "sp", externalId: "", view: FILE_VIEW },
        })
      )
    ).rejects.toThrow(/space and externalId/i);
  });

  it("filters timeseries annotations from diagram display results", async () => {
    const dmsEdge = {
      externalId: "ann-ts-filtered",
      space: TEST_INSTANCE_SPACE,
      endNode: { space: TEST_INSTANCE_SPACE, externalId: "ts-ext-filtered" },
      properties: {
        cdf_cdm: {
          "CogniteDiagramAnnotation/v1": {
            startNodeXMin: 0.1,
            startNodeYMin: 0.2,
            startNodeXMax: 0.3,
            startNodeYMax: 0.4,
            startNodePageNumber: 1,
          },
        },
      },
    };
    const retrieveMock = vi
      .fn()
      .mockImplementation(
        ({ sources }: { sources?: Array<{ source?: { externalId?: string } }> }) => {
          const viewExternalId = sources?.[0]?.source?.externalId;
          if (viewExternalId === TS_VIEW.externalId) {
            return Promise.resolve({
              items: [
                {
                  space: TEST_INSTANCE_SPACE,
                  externalId: "ts-ext-filtered",
                },
              ],
            });
          }
          return Promise.resolve({ items: [] });
        }
      );
    const sdk = {
      instances: {
        list: vi.fn().mockResolvedValue({ items: [dmsEdge], nextCursor: undefined }),
        retrieve: retrieveMock,
      },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 99 }]) },
    } as unknown as CogniteClient;

    const result = await getAnnotationsFromCDF(
      sdk,
      DIAGRAM_VIEWS
    )(
      baseConfig({
        fileReference: {
          space: TEST_FILE_SPACE,
          externalId: "doc-ts-filtered-unique",
          view: FILE_VIEW,
        },
      })
    );

    expect(result).toHaveLength(0);
  });

  it("stops annotation pagination when a page returns no items but has a cursor", async () => {
    const sdk = {
      instances: {
        list: vi.fn().mockResolvedValueOnce({ items: [], nextCursor: "cursor-1" }),
        retrieve: vi.fn(),
      },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 1 }]) },
    } as unknown as CogniteClient;

    const result = await getAnnotationsFromCDF(
      sdk,
      DIAGRAM_VIEWS
    )(
      baseConfig({
        fileReference: { space: TEST_FILE_SPACE, externalId: "doc-empty-page", view: FILE_VIEW },
      })
    );

    expect(result).toEqual([]);
    expect(sdk.instances.list).toHaveBeenCalledTimes(1);
  });

  it("withAnnotationFetchLock serializes concurrent annotation fetches", async () => {
    clearAnnotationFetchCache();
    const order: string[] = [];
    const first = withAnnotationFetchLock(async () => {
      order.push("first-start");
      await new Promise((r) => setTimeout(r, 20));
      order.push("first-end");
      return "first";
    });
    const second = withAnnotationFetchLock(async () => {
      order.push("second-start");
      return "second";
    });
    await expect(Promise.all([first, second])).resolves.toEqual(["first", "second"]);
    expect(order.indexOf("first-end")).toBeLessThan(order.indexOf("second-start"));
  });

  it("classifies diagrams.TimeSeriesLink edges from edge type", async () => {
    const dmsEdge = {
      externalId: "ann-ts-link",
      space: TEST_INSTANCE_SPACE,
      type: { space: "cdf_cdm", externalId: "diagrams.TimeSeriesLink" },
      endNode: { space: TEST_INSTANCE_SPACE, externalId: "ts-ext-1" },
      properties: {
        cdf_cdm: {
          "CogniteDiagramAnnotation/v1": {
            startNodeXMin: 0.1,
            startNodeYMin: 0.2,
            startNodeXMax: 0.3,
            startNodeYMax: 0.4,
            startNodePageNumber: 1,
            endNodeText: "TS label",
          },
        },
      },
    };
    const sdk = {
      instances: {
        list: vi.fn().mockResolvedValue({ items: [dmsEdge], nextCursor: undefined }),
        retrieve: vi.fn().mockResolvedValue({ items: [] }),
      },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 99 }]) },
    } as unknown as CogniteClient;

    const result = await getAnnotationsFromCDF(
      sdk,
      DIAGRAM_VIEWS
    )(
      baseConfig({
        fileReference: { space: TEST_FILE_SPACE, externalId: "doc-ts-link", view: FILE_VIEW },
      })
    );

    expect(result).toHaveLength(0);
    expect(sdk.instances.list).toHaveBeenCalled();
  });

  it("paginates annotation list when nextCursor is returned", async () => {
    const edgePage1 = {
      externalId: "ann-page-1",
      space: TEST_INSTANCE_SPACE,
      type: { space: "cdf_cdm", externalId: "diagrams.AssetLink" },
      endNode: { space: TEST_INSTANCE_SPACE, externalId: "asset-page-1" },
      properties: {
        cdf_cdm: {
          "CogniteDiagramAnnotation/v1": {
            startNodeXMin: 0.1,
            startNodeYMin: 0.2,
            startNodeXMax: 0.3,
            startNodeYMax: 0.4,
            startNodePageNumber: 1,
          },
        },
      },
    };
    const edgePage2 = {
      externalId: "ann-page-2",
      space: TEST_INSTANCE_SPACE,
      type: { space: "cdf_cdm", externalId: "diagrams.AssetLink" },
      endNode: { space: TEST_INSTANCE_SPACE, externalId: TEST_ASSET_EXTERNAL_ID },
      properties: {
        cdf_cdm: {
          "CogniteDiagramAnnotation/v1": {
            startNodeXMin: 0.2,
            startNodeYMin: 0.3,
            startNodeXMax: 0.4,
            startNodeYMax: 0.5,
            startNodePageNumber: 1,
          },
        },
      },
    };
    const listMock = vi
      .fn()
      .mockResolvedValueOnce({ items: [edgePage1], nextCursor: "cursor-1" })
      .mockResolvedValueOnce({ items: [edgePage2], nextCursor: undefined });
    const sdk = {
      instances: { list: listMock, retrieve: vi.fn().mockResolvedValue({ items: [] }) },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 1 }]) },
    } as unknown as CogniteClient;

    const result = await getAnnotationsFromCDF(
      sdk,
      DIAGRAM_VIEWS
    )(
      baseConfig({
        fileReference: { space: TEST_FILE_SPACE, externalId: "doc-paged-unique", view: FILE_VIEW },
      })
    );

    expect(listMock).toHaveBeenCalledTimes(2);
    expect(result.length).toBeGreaterThanOrEqual(1);
    expect(result.some((a) => a.metadata.assetExternalId === TEST_ASSET_EXTERNAL_ID)).toBe(true);
  });

  it("throws file-not-found message when download list is empty", async () => {
    vi.useFakeTimers();
    const sdk = {
      files: {
        getDownloadUrls: vi.fn().mockResolvedValue([]),
      },
    } as unknown as CogniteClient;

    const promise = getFileFromCDF(sdk)(
      baseConfig({
        fileReference: { space: "sp-empty", externalId: "doc-empty-list", view: FILE_VIEW },
      })
    );
    const assertion = expect(promise).rejects.toThrow(/File content not available/i);
    await vi.runAllTimersAsync();
    await assertion;
    vi.useRealTimers();
  });

  it("handles nested cognite error code 400 objects", async () => {
    const sdk = {
      files: {
        getDownloadUrls: vi.fn().mockRejectedValue({ error: { code: 400 } }),
      },
    } as unknown as CogniteClient;

    await expect(
      getFileFromCDF(sdk)(
        baseConfig({
          fileReference: { space: "sp-nested", externalId: "doc-nested-400", view: FILE_VIEW },
        })
      )
    ).rejects.toThrow(/File content not available/i);
  });

  it("continues when membership retrieve fails for one view", async () => {
    const dmsEdge = {
      externalId: "ann-membership-fail",
      space: TEST_INSTANCE_SPACE,
      type: { space: "cdf_cdm", externalId: "diagrams.AssetLink" },
      endNode: { space: TEST_INSTANCE_SPACE, externalId: TEST_ASSET_EXTERNAL_ID },
      properties: {
        cdf_cdm: {
          "CogniteDiagramAnnotation/v1": {
            startNodeXMin: 0.1,
            startNodeYMin: 0.2,
            startNodeXMax: 0.3,
            startNodeYMax: 0.4,
            startNodePageNumber: 1,
          },
        },
      },
    };
    const retrieveMock = vi
      .fn()
      .mockImplementation(
        ({ sources }: { sources?: Array<{ source?: { externalId?: string } }> }) => {
          const viewExternalId = sources?.[0]?.source?.externalId;
          if (viewExternalId === TEST_ASSET_VIEW.externalId) {
            return Promise.reject(new Error("membership failed"));
          }
          return Promise.resolve({ items: [] });
        }
      );
    const sdk = {
      instances: {
        list: vi.fn().mockResolvedValue({ items: [dmsEdge], nextCursor: undefined }),
        retrieve: retrieveMock,
      },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 99 }]) },
    } as unknown as CogniteClient;

    const result = await getAnnotationsFromCDF(
      sdk,
      DIAGRAM_VIEWS
    )(
      baseConfig({
        fileReference: {
          space: TEST_FILE_SPACE,
          externalId: "doc-membership-fail",
          view: FILE_VIEW,
        },
      })
    );

    expect(result).toHaveLength(1);
    expect(result[0]?.metadata.assetExternalId).toBe(TEST_ASSET_EXTERNAL_ID);
  });

  it("classifies diagrams.FileLink edges before diagram display filter removes them", async () => {
    const dmsEdge = {
      externalId: "ann-file-link",
      space: TEST_INSTANCE_SPACE,
      type: { space: "cdf_cdm", externalId: "diagrams.FileLink" },
      endNode: { space: TEST_INSTANCE_SPACE, externalId: "linked-file" },
      properties: {
        cdf_cdm: {
          "CogniteDiagramAnnotation/v1": {
            startNodeXMin: 0.1,
            startNodeYMin: 0.2,
            startNodeXMax: 0.3,
            startNodeYMax: 0.4,
            startNodePageNumber: 1,
          },
        },
      },
    };
    const sdk = {
      instances: {
        list: vi.fn().mockResolvedValue({ items: [dmsEdge], nextCursor: undefined }),
        retrieve: vi.fn().mockResolvedValue({ items: [] }),
      },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 99 }]) },
    } as unknown as CogniteClient;

    const result = await getAnnotationsFromCDF(
      sdk,
      DIAGRAM_VIEWS
    )(
      baseConfig({
        fileReference: {
          space: TEST_FILE_SPACE,
          externalId: "doc-file-link-type",
          view: FILE_VIEW,
        },
      })
    );

    expect(result).toHaveLength(0);
    expect(sdk.instances.list).toHaveBeenCalled();
  });

  it("uses default diagram views when custom views are not provided", async () => {
    const listMock = vi.fn().mockResolvedValue({ items: [], nextCursor: undefined });
    const sdk = {
      instances: { list: listMock, retrieve: vi.fn().mockResolvedValue({ items: [] }) },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 1 }]) },
    } as unknown as CogniteClient;

    await getAnnotationsFromCDF(sdk)(
      baseConfig({
        fileReference: { space: TEST_FILE_SPACE, externalId: "doc-default-views", view: FILE_VIEW },
      })
    );

    expect(listMock).toHaveBeenCalled();
  });

  it("maps annotation status and label text onto metadata", async () => {
    const dmsEdge = {
      externalId: "ann-meta",
      space: TEST_INSTANCE_SPACE,
      type: { space: "cdf_cdm", externalId: "diagrams.AssetLink" },
      endNode: { space: TEST_INSTANCE_SPACE, externalId: TEST_ASSET_EXTERNAL_ID },
      properties: {
        cdf_cdm: {
          "CogniteDiagramAnnotation/v1": {
            status: "Approved",
            startNodeText: "Pump label",
            startNodeXMin: 0.1,
            startNodeYMin: 0.2,
            startNodeXMax: 0.3,
            startNodeYMax: 0.4,
            startNodePageNumber: 2,
          },
        },
      },
    };
    const sdk = {
      instances: {
        list: vi.fn().mockResolvedValue({ items: [dmsEdge], nextCursor: undefined }),
        retrieve: vi.fn().mockResolvedValue({ items: [] }),
      },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 99 }]) },
    } as unknown as CogniteClient;

    const result = await getAnnotationsFromCDF(
      sdk,
      DIAGRAM_VIEWS
    )(
      baseConfig({
        fileReference: { space: TEST_FILE_SPACE, externalId: "doc-meta-fields", view: FILE_VIEW },
      })
    );

    expect(result[0]?.metadata.status).toBe("Approved");
    expect(result[0]?.metadata.text).toBe("Pump label");
    expect(result[0]?.metadata.page).toBe(2);
  });

  it("filters rejected asset annotations from diagram display", async () => {
    const dmsEdge = {
      externalId: "ann-rejected",
      space: TEST_INSTANCE_SPACE,
      type: { space: "cdf_cdm", externalId: "diagrams.AssetLink" },
      endNode: { space: TEST_INSTANCE_SPACE, externalId: TEST_ASSET_EXTERNAL_ID },
      properties: {
        cdf_cdm: {
          "CogniteDiagramAnnotation/v1": {
            status: "rejected",
            startNodeXMin: 0.1,
            startNodeYMin: 0.2,
            startNodeXMax: 0.3,
            startNodeYMax: 0.4,
            startNodePageNumber: 1,
          },
        },
      },
    };
    const sdk = {
      instances: {
        list: vi.fn().mockResolvedValue({ items: [dmsEdge], nextCursor: undefined }),
        retrieve: vi.fn().mockResolvedValue({ items: [] }),
      },
      files: { retrieve: vi.fn().mockResolvedValue([{ id: 99 }]) },
    } as unknown as CogniteClient;

    const result = await getAnnotationsFromCDF(
      sdk,
      DIAGRAM_VIEWS
    )(
      baseConfig({
        fileReference: { space: TEST_FILE_SPACE, externalId: "doc-rejected", view: FILE_VIEW },
      })
    );

    expect(result).toHaveLength(0);
  });
});

describe("getAnnotationsFromCDF fresh reads", () => {
  beforeEach(() => {
    clearAnnotationFetchCache();
  });

  const edge = (externalId: string, typed = true) => ({
    externalId,
    space: TEST_INSTANCE_SPACE,
    ...(typed ? { type: { space: "cdf_cdm", externalId: "diagrams.AssetLink" } } : {}),
    endNode: { space: TEST_INSTANCE_SPACE, externalId: TEST_ASSET_EXTERNAL_ID },
    properties: {
      cdf_cdm: {
        "CogniteDiagramAnnotation/v1": {
          startNodeXMin: 0.1,
          startNodeYMin: 0.2,
          startNodeXMax: 0.3,
          startNodeYMax: 0.4,
          startNodePageNumber: 1,
        },
      },
    },
  });
  const config = baseConfig({
    id: "sheet-1",
    fileReference: { space: TEST_FILE_SPACE, externalId: "doc-fresh", view: FILE_VIEW },
  });
  const idsOf = (annotations: { id: string }[]) => annotations.map((a) => a.id);

  it("reads CDF again instead of using the cache, and refreshes that file's cache entry", async () => {
    const client = createMockCogniteClient();
    const list = vi
      .spyOn(client.instances, "list")
      .mockResolvedValueOnce({ items: [edge("old")] } as never)
      .mockResolvedValueOnce({ items: [edge("new")] } as never);
    const read = getAnnotationsFromCDF(client, DIAGRAM_VIEWS);

    expect(idsOf(await read(config))).toEqual(["sheet-1-old"]);
    expect(idsOf(await read(config, { fresh: true }))).toEqual(["sheet-1-new"]);
    expect(idsOf(await read(config))).toEqual(["sheet-1-new"]);
    expect(list).toHaveBeenCalledTimes(2);
  });

  it("throws when the read fails instead of answering 'no annotations'", async () => {
    const client = createMockCogniteClient();
    vi.spyOn(client.instances, "list").mockRejectedValue(new Error("DMS list failed"));
    const read = getAnnotationsFromCDF(client, DIAGRAM_VIEWS);

    await expect(read(config, { fresh: true })).rejects.toThrow("DMS list failed");
    expect(await read(config)).toEqual([]);
  });

  it("throws when a view lookup fails, so no annotation loses its asset link", async () => {
    const client = createMockCogniteClient();
    vi.spyOn(client.instances, "list").mockResolvedValue({
      items: [edge("untyped", false)],
    } as never);
    vi.spyOn(client.instances, "retrieve").mockRejectedValue(new Error("membership failed"));
    const read = getAnnotationsFromCDF(client, DIAGRAM_VIEWS);

    await expect(read(config, { fresh: true })).rejects.toThrow("membership failed");
  });

  it("waits its turn in the annotation fetch lock and gives up when cancelled meanwhile", async () => {
    const client = createMockCogniteClient();
    const list = vi.spyOn(client.instances, "list");
    const read = getAnnotationsFromCDF(client, DIAGRAM_VIEWS);
    let release: () => void = () => {};
    let earlierFetch: Promise<void> = Promise.resolve();
    await new Promise<void>((started) => {
      earlierFetch = withAnnotationFetchLock(
        () =>
          new Promise<void>((resolve) => {
            release = resolve;
            started();
          })
      );
    });
    const controller = new AbortController();

    const pending = read(config, { fresh: true, signal: controller.signal });
    controller.abort();
    release();
    await earlierFetch;

    await expect(pending).rejects.toThrow();
    expect(list).not.toHaveBeenCalled();
  });
});
