import { APP_SETTINGS_DEFAULTS } from "@/Blueprint/service/app-settings.service";
import { describe, expect, it } from "vitest";

import {
  cdfResourceAriaLabel,
  fusionUrlForCdfResource,
  resolveCdfFusionViews,
} from "./cdf-fusion-url";

describe("resolveCdfFusionViews", () => {
  it("falls back to defaults when config views are missing", () => {
    const views = resolveCdfFusionViews({} as typeof APP_SETTINGS_DEFAULTS);
    expect(views.asset.externalId).toBe("CogniteAsset");
    expect(views.ts.externalId).toBe("CogniteTimeSeries");
    expect(views.file.externalId).toBe("CogniteFile");
  });
});

describe("fusionUrlForCdfResource", () => {
  const views = resolveCdfFusionViews(APP_SETTINGS_DEFAULTS);

  it("builds asset fusion URLs", () => {
    const url = fusionUrlForCdfResource(
      { type: "asset", externalId: "asset-1", space: "sp" },
      views
    );
    expect(url).toContain("asset-1");
  });

  it("builds time series fusion URLs", () => {
    const url = fusionUrlForCdfResource({ type: "timeSeries", externalId: "ts-1" }, views);
    expect(url).toContain("ts-1");
  });

  it("builds file fusion URLs", () => {
    const url = fusionUrlForCdfResource({ type: "file", externalId: "file-1" }, views);
    expect(url).toContain("file-1");
  });
});

describe("cdfResourceAriaLabel", () => {
  it("returns labels per resource type", () => {
    expect(cdfResourceAriaLabel({ type: "asset", externalId: "a" })).toBe("Open asset in Search");
    expect(cdfResourceAriaLabel({ type: "timeSeries", externalId: "t" })).toBe(
      "Open time series in Search"
    );
    expect(cdfResourceAriaLabel({ type: "file", externalId: "f" })).toBe("Open file in Search");
  });
});
