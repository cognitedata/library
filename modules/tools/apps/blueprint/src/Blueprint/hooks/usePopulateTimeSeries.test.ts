import { createMockCogniteClient, renderHookWithProviders } from "@/test-utils";
import * as cdmHelpers from "@/utils/cdf/cdm-helpers";
import * as dmsConcurrency from "@/utils/cdf/dms-concurrency";
import * as reactUtils from "@/utils/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { usePopulateTimeSeries } from "./usePopulateTimeSeries";

vi.mock("@/config/customerSettings", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/config/customerSettings")>()),
  getHiddenTimeSeriesPrefixes: () => ["copy-"],
}));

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

vi.mock("@/utils/react", () => ({
  CACHE_STALE_TIME: { MEDIUM: 60_000, SHORT: 30_000, LONG: 300_000 },
  useSDK: vi.fn(),
}));

describe("usePopulateTimeSeries", () => {
  const assetShapes = [{ shapeId: "shape-1", assetExternalId: "asset-a", assetName: "Asset A" }];

  beforeEach(() => {
    vi.clearAllMocks();
    vi.spyOn(dmsConcurrency, "withDmsLeafRetry").mockImplementation((_label, fn) => fn());
    vi.spyOn(dmsConcurrency, "withDmsRetry").mockImplementation((_label, fn) => fn());
    vi.spyOn(cdmHelpers, "searchTimeSeries").mockResolvedValue([]);
  });

  it("does not fetch when modal is closed and stays idle when no asset shapes are provided", () => {
    const client = createMockCogniteClient();
    client.instances.list = vi.fn();
    vi.mocked(reactUtils.useSDK).mockReturnValue({ sdk: client, isLoading: false });

    renderHookWithProviders(
      () => usePopulateTimeSeries(assetShapes, new Set(), { ruleTags: ["SITE_A"], isOpen: false }),
      { mockClient: client }
    );
    expect(client.instances.list).not.toHaveBeenCalled();

    const { result } = renderHookWithProviders(() => usePopulateTimeSeries([]), {
      mockClient: client,
    });
    expect(result.current.isLoading).toBe(false);
    expect(result.current.assetsWithTs).toEqual([]);
  });
});
