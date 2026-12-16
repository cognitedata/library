import * as shapeLabel from "@/Blueprint/utils/shapeCommentResourceLabel";
import { createMockCogniteClient } from "@/test-utils";
import { renderHookWithProviders } from "@/test-utils";
import * as cdmHelpers from "@/utils/cdf/cdm-helpers";
import { waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { useShapeResourceDescription } from "./useShapeResourceDescription";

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

describe("useShapeResourceDescription", () => {
  const sdk = createMockCogniteClient();

  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("returns idle state when panel closed", () => {
    vi.spyOn(shapeLabel, "getShapeCommentResourceContext").mockReturnValue({
      resourceType: "asset",
      externalId: "a1",
    } as never);

    const { result } = renderHookWithProviders(() =>
      useShapeResourceDescription({
        open: false,
        shapeId: "shape-1",
        ornateShapes: [],
        ornate: null,
        sdk,
      })
    );

    expect(result.current.loading).toBe(false);
    expect(result.current.description).toBeUndefined();
  });

  it("shows file mime hint without SDK call", async () => {
    vi.spyOn(shapeLabel, "getShapeCommentResourceContext").mockReturnValue({
      resourceType: "file",
      fileHint: "application/pdf",
    } as never);

    const { result } = renderHookWithProviders(() =>
      useShapeResourceDescription({
        open: true,
        shapeId: "shape-1",
        ornateShapes: [],
        ornate: null,
        sdk,
      })
    );

    await waitFor(() => expect(result.current.description).toBe("Type: application/pdf"));
    expect(result.current.loading).toBe(false);
  });

  it("loads asset description from CDF", async () => {
    vi.spyOn(shapeLabel, "getShapeCommentResourceContext").mockReturnValue({
      resourceType: "asset",
      externalId: "asset-1",
      instanceSpace: "cdf_cdm",
    } as never);
    vi.spyOn(cdmHelpers, "retrieveAsset").mockResolvedValue({
      description: "  Asset desc  ",
    } as never);

    const { result } = renderHookWithProviders(() =>
      useShapeResourceDescription({
        open: true,
        shapeId: "shape-1",
        ornateShapes: [],
        ornate: null,
        sdk,
      })
    );

    await waitFor(() => expect(result.current.description).toBe("Asset desc"));
    expect(result.current.loading).toBe(false);
  });

  it("loads timeseries description from CDF", async () => {
    vi.spyOn(shapeLabel, "getShapeCommentResourceContext").mockReturnValue({
      resourceType: "timeseries",
      externalId: "ts-1",
      instanceSpace: "cdf_cdm",
    } as never);
    vi.spyOn(cdmHelpers, "retrieveTimeSeries_single").mockResolvedValue({
      description: "TS desc",
    } as never);

    const { result } = renderHookWithProviders(() =>
      useShapeResourceDescription({
        open: true,
        shapeId: "shape-1",
        ornateShapes: [],
        ornate: null,
        sdk,
      })
    );

    await waitFor(() => expect(result.current.description).toBe("TS desc"));
  });

  it("clears description on retrieve error", async () => {
    vi.spyOn(shapeLabel, "getShapeCommentResourceContext").mockReturnValue({
      resourceType: "asset",
      externalId: "asset-1",
    } as never);
    vi.spyOn(cdmHelpers, "retrieveAsset").mockRejectedValue(new Error("fail"));

    const { result } = renderHookWithProviders(() =>
      useShapeResourceDescription({
        open: true,
        shapeId: "shape-1",
        ornateShapes: [],
        ornate: null,
        sdk,
      })
    );

    await waitFor(() => expect(result.current.loading).toBe(false));
    expect(result.current.description).toBeUndefined();
  });

  it("clears description for file resource without mime hint", async () => {
    vi.spyOn(shapeLabel, "getShapeCommentResourceContext").mockReturnValue({
      resourceType: "file",
    } as never);

    const { result } = renderHookWithProviders(() =>
      useShapeResourceDescription({
        open: true,
        shapeId: "shape-1",
        ornateShapes: [],
        ornate: null,
        sdk,
      })
    );

    await waitFor(() => expect(result.current.loading).toBe(false));
    expect(result.current.description).toBeUndefined();
  });

  it("returns undefined description when timeseries has blank description", async () => {
    vi.spyOn(shapeLabel, "getShapeCommentResourceContext").mockReturnValue({
      resourceType: "timeseries",
      externalId: "ts-1",
      instanceSpace: "cdf_cdm",
    } as never);
    vi.spyOn(cdmHelpers, "retrieveTimeSeries_single").mockResolvedValue({
      description: "   ",
    } as never);

    const { result } = renderHookWithProviders(() =>
      useShapeResourceDescription({
        open: true,
        shapeId: "shape-1",
        ornateShapes: [],
        ornate: null,
        sdk,
      })
    );

    await waitFor(() => expect(result.current.loading).toBe(false));
    expect(result.current.description).toBeUndefined();
  });

  it("skips fetch when sdk is unavailable", () => {
    vi.spyOn(shapeLabel, "getShapeCommentResourceContext").mockReturnValue({
      resourceType: "asset",
      externalId: "asset-1",
    } as never);
    const retrieveAsset = vi.spyOn(cdmHelpers, "retrieveAsset");

    const { result } = renderHookWithProviders(() =>
      useShapeResourceDescription({
        open: true,
        shapeId: "shape-1",
        ornateShapes: [],
        ornate: null,
        sdk: undefined,
      })
    );

    expect(result.current.loading).toBe(false);
    expect(retrieveAsset).not.toHaveBeenCalled();
    retrieveAsset.mockRestore();
  });

  it("skips fetch when external id is blank", async () => {
    vi.spyOn(shapeLabel, "getShapeCommentResourceContext").mockReturnValue({
      resourceType: "asset",
      externalId: "   ",
    } as never);
    const retrieveAsset = vi.spyOn(cdmHelpers, "retrieveAsset");

    const { result } = renderHookWithProviders(() =>
      useShapeResourceDescription({
        open: true,
        shapeId: "shape-1",
        ornateShapes: [],
        ornate: null,
        sdk,
      })
    );

    await waitFor(() => expect(result.current.loading).toBe(false));
    expect(result.current.description).toBeUndefined();
    expect(retrieveAsset).not.toHaveBeenCalled();
    retrieveAsset.mockRestore();
  });

  it("returns undefined when asset description is blank", async () => {
    vi.spyOn(shapeLabel, "getShapeCommentResourceContext").mockReturnValue({
      resourceType: "asset",
      externalId: "asset-1",
    } as never);
    vi.spyOn(cdmHelpers, "retrieveAsset").mockResolvedValue({ description: "   " } as never);

    const { result } = renderHookWithProviders(() =>
      useShapeResourceDescription({
        open: true,
        shapeId: "shape-1",
        ornateShapes: [],
        ornate: null,
        sdk,
      })
    );

    await waitFor(() => expect(result.current.loading).toBe(false));
    expect(result.current.description).toBeUndefined();
  });

  it("clears description for unsupported resource types", async () => {
    vi.spyOn(shapeLabel, "getShapeCommentResourceContext").mockReturnValue({
      resourceType: "unknown",
    } as never);

    const { result } = renderHookWithProviders(() =>
      useShapeResourceDescription({
        open: true,
        shapeId: "shape-1",
        ornateShapes: [],
        ornate: null,
        sdk,
      })
    );

    await waitFor(() => expect(result.current.loading).toBe(false));
    expect(result.current.description).toBeUndefined();
  });

  it("returns undefined when asset description is null", async () => {
    vi.spyOn(shapeLabel, "getShapeCommentResourceContext").mockReturnValue({
      resourceType: "asset",
      externalId: "asset-1",
    } as never);
    vi.spyOn(cdmHelpers, "retrieveAsset").mockResolvedValue({ description: null } as never);

    const { result } = renderHookWithProviders(() =>
      useShapeResourceDescription({
        open: true,
        shapeId: "shape-1",
        ornateShapes: [],
        ornate: null,
        sdk,
      })
    );

    await waitFor(() => expect(result.current.loading).toBe(false));
    expect(result.current.description).toBeUndefined();
  });
});
