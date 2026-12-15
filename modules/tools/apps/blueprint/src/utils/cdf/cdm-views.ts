/**
 * Cognite Core Data Model (CDM) View Accessors
 *
 * View references are read from the installed Blueprint config node (`dataModel.views`).
 */
import { getAppConfig } from "@/app-config";
import type { ViewReference } from "./index";

function toViewRef(triplet: {
  space: string;
  externalId: string;
  version?: string;
}): ViewReference {
  return {
    space: triplet.space,
    externalId: triplet.externalId,
    version: triplet.version ?? "v1",
  };
}

export function getCdmSpace(): string {
  return getAppConfig().dataModel.views.asset.space;
}

export function getCogniteAssetView(): ViewReference {
  return toViewRef(getAppConfig().dataModel.views.asset);
}

export function getCogniteTimeSeriesView(): ViewReference {
  return toViewRef(getAppConfig().dataModel.views.timeSeries);
}

export function getCogniteFileView(): ViewReference {
  return toViewRef(getAppConfig().dataModel.views.file);
}

export function getCogniteEquipmentView(): ViewReference {
  return toViewRef(getAppConfig().dataModel.views.equipment);
}

export function getCogniteDescribableView(): ViewReference {
  return toViewRef(getAppConfig().dataModel.views.describable);
}
