import { createMockCogniteClient } from "@/test-utils";
import { renderHookWithProviders } from "@/test-utils";
import * as cdfUtils from "@/utils/cdf";
import * as cdmHelpers from "@/utils/cdf/cdm-helpers";
import * as dmsConcurrency from "@/utils/cdf/dms-concurrency";
import * as reactUtils from "@/utils/react";
import { act, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { usePopulateDocuments } from "./usePopulateDocuments";

// Consumed via direct hook import; stubbed to supply default app config without provider setup.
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

// Consumed via direct hook import; stubbed to control the SDK client instance and cache settings.
vi.mock("@/utils/react", () => ({
  CACHE_STALE_TIME: { MEDIUM: 60_000, SHORT: 30_000, LONG: 300_000 },
  useSDK: vi.fn(),
}));

const pdfInstance = {
  externalId: "doc-1",
  space: "cdf_cdm",
  name: "Manual.pdf",
  mimeType: "application/pdf",
};

const textInstance = {
  externalId: "doc-2",
  space: "cdf_cdm",
  name: "Notes.txt",
  mimeType: "text/plain",
};

describe("usePopulateDocuments", () => {
  const assetShapes = [{ assetExternalId: "asset-a", assetSpace: "sp" }];

  beforeEach(() => {
    vi.clearAllMocks();
    vi.spyOn(dmsConcurrency, "withDmsLeafRetry").mockImplementation((_label, fn) => fn());
    vi.spyOn(cdmHelpers, "searchFiles").mockResolvedValue([]);
    vi.spyOn(cdfUtils, "extractInstanceProps").mockImplementation((node) => node as never);
  });

  it("does not fetch when modal is closed", () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn();
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });

    renderHookWithProviders(
      () =>
        usePopulateDocuments(new Set(), {
          isOpen: false,
          searchQuery: "manual",
          assetShapes,
        }),
      { mockClient: client }
    );

    expect(cdmHelpers.searchFiles).not.toHaveBeenCalled();
    expect(client.instances.list).not.toHaveBeenCalled();
  });

  it("fetches linked, recently updated, and recently added when search is empty", async () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockResolvedValue({
      items: [{ externalId: "linked-1", mimeType: "application/pdf" }],
      nextCursor: undefined,
    });
    client.instances.search = vi.fn(async (request: { sort?: Array<{ property: string[] }> }) => ({
      items: [
        {
          externalId: request.sort?.[0]?.property[0] === "createdTime" ? "added-1" : "updated-1",
          mimeType: "application/pdf",
        },
      ],
    })) as never;

    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });

    const { result } = renderHookWithProviders(
      () =>
        usePopulateDocuments(new Set(), {
          isOpen: true,
          searchQuery: "",
          assetShapes,
        }),
      { mockClient: client }
    );

    await waitFor(() => {
      expect(result.current.linkedFiles).toHaveLength(1);
      expect(result.current.recentlyUpdatedFiles).toHaveLength(1);
      expect(result.current.recentlyAddedFiles).toHaveLength(1);
    });

    expect(result.current.linkedFiles[0]?.externalId).toBe("linked-1");
    expect(result.current.recentlyUpdatedFiles[0]?.externalId).toBe("updated-1");
    expect(result.current.recentlyAddedFiles[0]?.externalId).toBe("added-1");
    expect(cdmHelpers.searchFiles).not.toHaveBeenCalled();
  });

  it("builds linked query with assets containsAny filter", async () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockResolvedValue({ items: [], nextCursor: undefined });
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });

    renderHookWithProviders(
      () =>
        usePopulateDocuments(new Set(), {
          isOpen: true,
          searchQuery: "",
          assetShapes,
        }),
      { mockClient: client }
    );

    await waitFor(() => {
      expect(client.instances.list).toHaveBeenCalled();
    });

    const linkedCall = vi.mocked(client.instances.list).mock.calls.find((call) => {
      const filter = (call[0] as { filter?: { containsAny?: { property?: string[] } } }).filter;
      return filter?.containsAny?.property?.includes("assets");
    });

    expect(linkedCall).toBeDefined();
    expect(
      (linkedCall![0] as { filter: { containsAny: { values: unknown[] } } }).filter.containsAny
        .values
    ).toEqual([{ space: "sp", externalId: "asset-a" }]);
  });

  it("asks the search endpoint for recently updated and added, sorted by the instance's times", async () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn().mockResolvedValue({ items: [], nextCursor: undefined });
    client.instances.search = vi.fn().mockResolvedValue({ items: [] });
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });

    renderHookWithProviders(
      () =>
        usePopulateDocuments(new Set(), {
          isOpen: true,
          searchQuery: "",
          assetShapes: [],
        }),
      { mockClient: client }
    );

    await waitFor(() => {
      expect(client.instances.search).toHaveBeenCalledTimes(2);
    });

    const sorts = vi
      .mocked(client.instances.search)
      .mock.calls.map((call) => (call[0] as { sort?: Array<{ property: string[] }> }).sort);

    expect(sorts).toContainEqual([{ property: ["lastUpdatedTime"], direction: "descending" }]);
    expect(sorts).toContainEqual([{ property: ["createdTime"], direction: "descending" }]);
    // instances.list cannot sort by these, so it is never asked to.
    expect(client.instances.list).not.toHaveBeenCalled();
  });

  it("falls back to an unsorted list when the search fails", async () => {
    const client = createMockCogniteClient();
    client.instances.search = vi.fn().mockRejectedValue(new Error("400"));
    client.instances.list = vi.fn().mockResolvedValue({
      items: [{ externalId: "doc-x", mimeType: "application/pdf" }],
      nextCursor: undefined,
    });
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });

    const { result } = renderHookWithProviders(
      () => usePopulateDocuments(new Set(), { isOpen: true, searchQuery: "", assetShapes: [] }),
      { mockClient: client }
    );

    await waitFor(() => {
      expect(result.current.recentlyUpdatedFiles).toHaveLength(1);
    });
    for (const call of vi.mocked(client.instances.list).mock.calls) {
      expect((call[0] as { sort?: unknown }).sort).toBeUndefined();
    }
  });

  it("returns PDF files from searchFiles when searching", async () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn();
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });
    vi.spyOn(cdmHelpers, "searchFiles").mockResolvedValue([pdfInstance, textInstance] as never);

    const { result } = renderHookWithProviders(
      () =>
        usePopulateDocuments(new Set(), {
          isOpen: true,
          searchQuery: "manual",
        }),
      { mockClient: client }
    );

    await waitFor(() => {
      expect(result.current.files).toHaveLength(1);
    });
    expect(result.current.files[0]?.externalId).toBe("doc-1");
    expect(client.instances.list).not.toHaveBeenCalled();
  });

  it("tracks selection across default sections by externalId", async () => {
    const client = createMockCogniteClient();
    const shared = { externalId: "shared-doc", mimeType: "application/pdf", name: "Shared.pdf" };
    client.instances.list = vi.fn().mockResolvedValue({ items: [shared], nextCursor: undefined });
    client.instances.search = vi.fn().mockResolvedValue({ items: [shared] });

    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });

    const { result } = renderHookWithProviders(
      () =>
        usePopulateDocuments(new Set(), {
          isOpen: true,
          searchQuery: "",
          assetShapes,
        }),
      { mockClient: client }
    );

    await waitFor(() => {
      expect(result.current.linkedFiles).toHaveLength(1);
    });

    act(() => {
      result.current.toggleItem(result.current.linkedFiles[0]!);
    });

    expect(result.current.isSelected(result.current.recentlyUpdatedFiles[0]!)).toBe(true);
    expect(result.current.selections).toHaveLength(1);
    expect(result.current.selections[0]?.externalId).toBe("shared-doc");
  });

  it("tracks selection and skips files already on canvas", async () => {
    const client = createMockCogniteClient();
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });
    vi.spyOn(cdmHelpers, "searchFiles").mockResolvedValue([
      pdfInstance,
      { ...pdfInstance, externalId: "doc-2", name: "Spec.pdf" },
    ] as never);

    const { result } = renderHookWithProviders(
      () =>
        usePopulateDocuments(new Set(["doc-2"]), {
          isOpen: true,
          searchQuery: "pdf",
        }),
      { mockClient: client }
    );

    await waitFor(() => {
      expect(result.current.files).toHaveLength(2);
    });

    expect(result.current.isOnCanvas(result.current.files[1]!)).toBe(true);

    act(() => {
      result.current.toggleItem(result.current.files[0]!);
    });

    expect(result.current.selections).toHaveLength(1);
    expect(result.current.selections[0]?.externalId).toBe("doc-1");

    act(() => {
      result.current.toggleItem(result.current.files[1]!);
    });
    expect(result.current.selections).toHaveLength(1);
  });

  it("selectAll skips files already on canvas", async () => {
    const client = createMockCogniteClient();
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });
    vi.spyOn(cdmHelpers, "searchFiles").mockResolvedValue([
      pdfInstance,
      { ...pdfInstance, externalId: "doc-2", name: "Spec.pdf" },
    ] as never);

    const { result } = renderHookWithProviders(
      () =>
        usePopulateDocuments(new Set(["doc-2"]), {
          isOpen: true,
          searchQuery: "pdf",
        }),
      { mockClient: client }
    );

    await waitFor(() => {
      expect(result.current.files).toHaveLength(2);
    });

    act(() => {
      result.current.selectAll(result.current.files);
    });

    expect(result.current.selections).toHaveLength(1);
    expect(result.current.selections[0]?.externalId).toBe("doc-1");
  });
});
