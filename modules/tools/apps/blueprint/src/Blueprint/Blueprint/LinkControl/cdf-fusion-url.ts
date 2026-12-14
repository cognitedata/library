import {
  APP_SETTINGS_DEFAULTS,
  type AppSettings,
  type ResourceViewConfig,
} from "@/Blueprint/service/app-settings.service";
import {
  generateDmsAssetFusionUrl,
  generateDmsFileSearchUrl,
  generateDmsTimeseriesFusionUrl,
} from "@/utils/fusionUrl";

import type { CdfResource } from "./types";

const DEFAULT_ASSET_VIEW: ResourceViewConfig = {
  space: "cdf_cdm",
  externalId: "CogniteAsset",
  version: "v1",
};

const DEFAULT_TS_VIEW: ResourceViewConfig = {
  space: "cdf_cdm",
  externalId: "CogniteTimeSeries",
  version: "v1",
};

const DEFAULT_FILE_VIEW: ResourceViewConfig = {
  space: "cdf_cdm",
  externalId: "CogniteFile",
  version: "v1",
};

export function resolveCdfFusionViews(config: AppSettings) {
  return {
    asset: config.Asset ?? APP_SETTINGS_DEFAULTS.Asset ?? DEFAULT_ASSET_VIEW,
    ts: config["Time Series"] ?? APP_SETTINGS_DEFAULTS["Time Series"] ?? DEFAULT_TS_VIEW,
    file: config.File ?? APP_SETTINGS_DEFAULTS.File ?? DEFAULT_FILE_VIEW,
  };
}

export function fusionUrlForCdfResource(
  resource: CdfResource,
  views: ReturnType<typeof resolveCdfFusionViews>
): string {
  if (resource.type === "asset") {
    return generateDmsAssetFusionUrl(
      resource.externalId,
      resource.space ?? "cdf_cdm",
      views.asset.space,
      views.asset.version,
      views.asset.externalId
    );
  }
  if (resource.type === "timeSeries") {
    return generateDmsTimeseriesFusionUrl(
      resource.externalId,
      resource.space ?? "cdf_cdm",
      views.ts.space,
      views.ts.version,
      views.ts.externalId
    );
  }
  return generateDmsFileSearchUrl(
    resource.externalId,
    resource.space ?? "cdf_cdm",
    views.file.space,
    views.file.version,
    views.file.externalId
  );
}

export function cdfResourceAriaLabel(resource: CdfResource): string {
  if (resource.type === "asset") return "Open asset in Search";
  if (resource.type === "timeSeries") return "Open time series in Search";
  return "Open file in Search";
}
