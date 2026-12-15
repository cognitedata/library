import { type AppSettings, getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";
import { pickLatestVersion, resolveLatestViewVersions } from "./resolve-view-versions";

function makeSettings(partial: Partial<AppSettings> = {}): AppSettings {
  return {
    fileInspectorFields: getAppSettingsFromNode().fileInspectorFields,
    assetCardFields: getAppSettingsFromNode().assetCardFields,
    ...partial,
  };
}

function mockViewsList(views: Array<{ externalId: string; version: string; space?: string }>) {
  return vi.fn().mockReturnValue({
    autoPagingToArray: vi.fn().mockResolvedValue(views),
  });
}

describe("pickLatestVersion", () => {
  it("returns the highest semver version", () => {
    expect(pickLatestVersion(["v1", "v3.2", "v2"])).toBe("v3.2");
  });

  it("compares numeric segments, not lexicographically", () => {
    expect(pickLatestVersion(["v10", "v9"])).toBe("v10");
  });

  it("returns undefined for an empty list", () => {
    expect(pickLatestVersion([])).toBeUndefined();
  });

  it("treats non-numeric version segments as zero", () => {
    expect(pickLatestVersion(["v1.0", "v1.beta"])).toBe("v1.0");
  });

  it("returns the sole version when only one candidate exists", () => {
    expect(pickLatestVersion(["v2"])).toBe("v2");
  });
});

describe("resolveLatestViewVersions", () => {
  it("resolves latest version from DMS when version is omitted in app.json", async () => {
    const viewsList = mockViewsList([
      { externalId: "CogniteTimeSeries", version: "v1" },
      { externalId: "CogniteTimeSeries", version: "v3.2" },
      { externalId: "CogniteTimeSeries", version: "v2" },
    ]);
    const sdk = createMockCogniteClient({
      views: { list: viewsList } as unknown as CogniteClient["views"],
    });

    const input = makeSettings({
      "Time Series": { space: "cdf_cdm", externalId: "CogniteTimeSeries" },
    });

    const result = await resolveLatestViewVersions(sdk, input);

    expect(result["Time Series"]?.version).toBe("v3.2");
    expect(viewsList).toHaveBeenCalledWith({
      space: "cdf_cdm",
      allVersions: true,
    });
  });

  it("keeps pinned version and does not query DMS", async () => {
    const viewsList = mockViewsList([{ externalId: "CogniteTimeSeries", version: "v3.2" }]);
    const sdk = createMockCogniteClient({
      views: { list: viewsList } as unknown as CogniteClient["views"],
    });

    const input = makeSettings({
      "Time Series": { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
    });

    const result = await resolveLatestViewVersions(sdk, input);

    expect(result["Time Series"]?.version).toBe("v1");
    expect(viewsList).not.toHaveBeenCalled();
  });

  it("returns input unchanged when DMS list throws and version was omitted", async () => {
    const sdk = createMockCogniteClient({
      views: {
        list: vi.fn().mockReturnValue({
          autoPagingToArray: vi.fn().mockRejectedValue(new Error("dms unavailable")),
        }),
      } as unknown as CogniteClient["views"],
    });

    const input = makeSettings({
      Asset: { space: "cdf_cdm", externalId: "CogniteAsset" },
    });

    const result = await resolveLatestViewVersions(sdk, input);

    expect(result.Asset).toEqual({ space: "cdf_cdm", externalId: "CogniteAsset" });
  });

  it("leaves version unset when DMS returns no matching views", async () => {
    const sdk = createMockCogniteClient({
      views: {
        list: mockViewsList([{ externalId: "OtherView", version: "v9" }]),
      } as unknown as CogniteClient["views"],
    });

    const input = makeSettings({
      File: { space: "cdf_cdm", externalId: "CogniteFile" },
    });

    const result = await resolveLatestViewVersions(sdk, input);

    expect(result.File).toEqual({ space: "cdf_cdm", externalId: "CogniteFile" });
  });

  it("skips resolution when space or externalId is missing", async () => {
    const viewsList = mockViewsList([]);
    const sdk = createMockCogniteClient({
      views: { list: viewsList } as unknown as CogniteClient["views"],
    });

    const input = makeSettings({
      Asset: { space: "", externalId: "CogniteAsset" },
      File: { space: "cdf_cdm", externalId: "" },
    });

    const result = await resolveLatestViewVersions(sdk, input);

    expect(result.Asset).toEqual({ space: "", externalId: "CogniteAsset" });
    expect(result.File).toEqual({ space: "cdf_cdm", externalId: "" });
    expect(viewsList).not.toHaveBeenCalled();
  });

  it("ignores views with empty version strings", async () => {
    const sdk = createMockCogniteClient({
      views: {
        list: mockViewsList([
          { externalId: "CogniteAsset", version: "" },
          { externalId: "CogniteAsset", version: "v2" },
        ]),
      } as unknown as CogniteClient["views"],
    });

    const input = makeSettings({
      Asset: { space: "cdf_cdm", externalId: "CogniteAsset" },
    });

    const result = await resolveLatestViewVersions(sdk, input);

    expect(result.Asset?.version).toBe("v2");
  });
});
