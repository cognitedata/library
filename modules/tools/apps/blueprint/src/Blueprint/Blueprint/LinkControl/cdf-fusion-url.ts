import { type AppSettings, getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import {
  getCdmSpace,
  getCogniteAssetView,
  getCogniteFileView,
  getCogniteTimeSeriesView,
} from "@/utils/cdf/cdm-views";
import {
  generateDmsAssetFusionUrl,
  generateDmsFileSearchUrl,
  generateDmsTimeseriesFusionUrl,
} from "@/utils/fusionUrl";

import type { CdfResource } from "./types";

export function resolveCdfFusionViews(config: AppSettings) {
  const nodeSettings = getAppSettingsFromNode();
  return {
    asset: config.Asset ?? nodeSettings.Asset ?? getCogniteAssetView(),
    ts: config["Time Series"] ?? nodeSettings["Time Series"] ?? getCogniteTimeSeriesView(),
    file: config.File ?? nodeSettings.File ?? getCogniteFileView(),
  };
}

export function fusionUrlForCdfResource(
  resource: CdfResource,
  views: ReturnType<typeof resolveCdfFusionViews>
): string {
  const defaultSpace = getCdmSpace();
  if (resource.type === "asset") {
    return generateDmsAssetFusionUrl(
      resource.externalId,
      resource.space ?? defaultSpace,
      views.asset.space,
      views.asset.version,
      views.asset.externalId
    );
  }
  if (resource.type === "timeSeries") {
    return generateDmsTimeseriesFusionUrl(
      resource.externalId,
      resource.space ?? defaultSpace,
      views.ts.space,
      views.ts.version,
      views.ts.externalId
    );
  }
  return generateDmsFileSearchUrl(
    resource.externalId,
    resource.space ?? defaultSpace,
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
