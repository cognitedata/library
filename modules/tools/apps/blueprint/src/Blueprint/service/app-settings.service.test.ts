import { describe, expect, it, vi } from "vitest";
import {
  APP_SETTINGS_DEFAULTS,
  type AppSettings,
  RULE_DATA_SOURCE_VIEW_KEYS,
  diagramAnnotationTriplet,
  findViewByExternalId,
  loadBundledAppJson,
  mergeAppJsonDataModelSettings,
  mergeBundledAndDmsDataModelSettings,
} from "./app-settings.service";

// loadBundledAppJson reads the bundled app.json; this fixture stands in for it so the test does
// not depend on the real projects and view versions listed there.
vi.mock("../../../app.json", () => ({
  default: {
    dataModelSettings: {
      Asset: { space: "sp_enterprise_model", externalId: "Asset", version: "v1.0.0" },
      "Time Series": { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
      File: { space: "sp_enterprise_model", externalId: "DocumentFile", version: "v1.0.0" },
    },
    projectOverrides: {
      "acme-dev": {
        dataModelSettings: { Asset: { version: "v1.0.2" }, File: { version: "v1.0.2" } },
      },
    },
  },
}));

describe("app-settings.service", () => {
  it("RULE_DATA_SOURCE_VIEW_KEYS excludes File (inspector-only)", () => {
    expect(RULE_DATA_SOURCE_VIEW_KEYS).toEqual(["Asset", "Time Series"]);
    expect(RULE_DATA_SOURCE_VIEW_KEYS).not.toContain("File");
  });

  it("findViewByExternalId returns a view from settings when present", () => {
    const settings: AppSettings = {
      ...APP_SETTINGS_DEFAULTS,
      Asset: { space: "s", externalId: "MyAsset", version: "v2" },
    };
    expect(findViewByExternalId(settings, "MyAsset")?.version).toBe("v2");
  });

  it("findViewByExternalId falls back to APP_SETTINGS_DEFAULTS", () => {
    const settings: AppSettings = { ...APP_SETTINGS_DEFAULTS };
    const fromDefaults = findViewByExternalId(settings, "CogniteAsset");
    expect(fromDefaults?.externalId).toBe("CogniteAsset");
  });

  it("findViewByExternalId returns undefined for unknown id with no default match", () => {
    const settings: AppSettings = {
      Asset: { space: "s", externalId: "OnlyThis", version: "v1" },
    };
    expect(findViewByExternalId(settings, "Nope")).toBeUndefined();
  });

  it("diagramAnnotationTriplet uses explicit settings and falls back to defaults for missing keys", () => {
    const partial: AppSettings = {
      Asset: { space: "a", externalId: "A", version: "1" },
    };
    const t = diagramAnnotationTriplet(partial);
    expect(t.assetView.externalId).toBe("A");
    expect(t.timeSeriesView).toEqual(APP_SETTINGS_DEFAULTS["Time Series"]);
    expect(t.fileView).toEqual(APP_SETTINGS_DEFAULTS.File);
  });

  it("mergeAppJsonDataModelSettings does not inherit default version when app.json omits it", () => {
    const merged = mergeAppJsonDataModelSettings({
      Asset: { space: "sp_custom", externalId: "CustomAsset" },
    });
    expect(merged.Asset).toEqual({ space: "sp_custom", externalId: "CustomAsset" });
    expect(merged["Time Series"]).toEqual(APP_SETTINGS_DEFAULTS["Time Series"]);
  });

  it("mergeAppJsonDataModelSettings preserves pinned version from app.json", () => {
    const merged = mergeAppJsonDataModelSettings({
      Asset: { space: "sp_custom", externalId: "CustomAsset", version: "v3.2" },
    });
    expect(merged.Asset?.version).toBe("v3.2");
  });

  it("mergeBundledAndDmsDataModelSettings keeps bundled view triplets over DMS", () => {
    const bundled: AppSettings = {
      ...APP_SETTINGS_DEFAULTS,
      Asset: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
    };
    const fromDms: AppSettings = {
      ...APP_SETTINGS_DEFAULTS,
      Asset: { space: "sp_enterprise", externalId: "Asset", version: "v1" },
      fileInspectorFields: ["name", "description"],
    };
    const merged = mergeBundledAndDmsDataModelSettings(bundled, fromDms);
    expect(merged.Asset).toEqual({ space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" });
    expect(merged.fileInspectorFields).toEqual(["name", "description"]);
  });

  it("loadBundledAppJson applies the overrides of the project the app runs in", async () => {
    const dev = await loadBundledAppJson("acme-dev");
    const prod = await loadBundledAppJson("acme-prod");
    expect(dev.dataModelSettings.Asset?.version).toBe("v1.0.2");
    expect(dev.dataModelSettings.File?.version).toBe("v1.0.2");
    expect(prod.dataModelSettings.Asset?.version).toBe("v1.0.0");
    expect(prod.dataModelSettings.File?.version).toBe("v1.0.0");
    expect(dev.dataModelSettings["Time Series"]).toEqual(prod.dataModelSettings["Time Series"]);
  });
});
