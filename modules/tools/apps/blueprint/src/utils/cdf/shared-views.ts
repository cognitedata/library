/**
 * Shared Infrastructure View Accessors
 *
 * View references are read from the installed Blueprint config node (`dataModel.views`).
 * Platform edge-type constants remain in code.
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

export function getSharedSpace(): string {
  return getAppConfig().dataModel.views.cdfUser.space;
}

export function getCdfUserView(): ViewReference {
  return toViewRef(getAppConfig().dataModel.views.cdfUser);
}

export function getCreatableView(): ViewReference {
  return toViewRef(getAppConfig().dataModel.views.creatable);
}
