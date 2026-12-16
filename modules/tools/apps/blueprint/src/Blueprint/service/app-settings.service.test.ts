import { installTestAppConfig } from "@/__mocks__/app-config";
import { beforeEach, describe, expect, it } from "vitest";
import {
  type AppSettings,
  RULE_DATA_SOURCE_VIEW_KEYS,
  diagramAnnotationTriplet,
  findViewByExternalId,
  getAppSettingsFromNode,
  resolveAssetCardFields,
  resolveFileInspectorFields,
  resolveTimeSeriesCardFields,
  resolvedAppView,
} from "./app-settings.service";

describe("app-settings.service", () => {
  beforeEach(() => {
    installTestAppConfig();
  });

  it("excludes File from RULE_DATA_SOURCE_VIEW_KEYS", () => {
    expect(RULE_DATA_SOURCE_VIEW_KEYS).toEqual(["Asset", "Time Series"]);
  });

  it("builds AppSettings from the installed config node", () => {
    const settings = getAppSettingsFromNode();
    expect(settings.Asset?.externalId).toBe("CogniteAsset");
    expect(settings["Time Series"]?.externalId).toBe("CogniteTimeSeries");
    expect(settings.File?.externalId).toBe("CogniteFile");
  });

  it("findViewByExternalId returns a view from settings or falls back to the node", () => {
    const settings: AppSettings = {
      ...getAppSettingsFromNode(),
      Asset: { space: "s", externalId: "MyAsset", version: "v2" },
    };
    expect(findViewByExternalId(settings, "MyAsset")?.space).toBe("s");
    expect(findViewByExternalId({}, "CogniteAsset")?.externalId).toBe("CogniteAsset");
  });

  it("diagramAnnotationTriplet fills missing keys from the node", () => {
    const partial: AppSettings = {
      Asset: { space: "s", externalId: "A", version: "v1" },
    };
    const t = diagramAnnotationTriplet(partial);
    expect(t.assetView.externalId).toBe("A");
    expect(t.timeSeriesView.externalId).toBe("CogniteTimeSeries");
    expect(t.fileView.externalId).toBe("CogniteFile");
  });

  it("resolvedAppView returns pinned version from settings or node", () => {
    expect(resolvedAppView({}, "Asset")).toEqual({
      space: "cdf_cdm",
      externalId: "CogniteAsset",
      version: "v1",
    });
  });

  it("resolves field lists from settings or falls back to the node fields", () => {
    expect(resolveFileInspectorFields({})).toEqual([
      "name",
      "description",
      "source",
      "uploadedTime",
    ]);
    expect(resolveAssetCardFields({})).toEqual([
      "description",
      "type",
      "assetClass",
      "tags",
      "parent",
    ]);
    expect(resolveTimeSeriesCardFields()).toEqual(["description", "unit", "type"]);
  });
});
