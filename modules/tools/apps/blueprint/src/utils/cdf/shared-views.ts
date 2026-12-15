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

export function getCogniteRuleSetView(): ViewReference {
  return toViewRef(getAppConfig().dataModel.views.ruleSet);
}

export function getCogniteRuleView(): ViewReference {
  return toViewRef(getAppConfig().dataModel.views.rule);
}

export function getCogniteRuleOutputView(): ViewReference {
  return toViewRef(getAppConfig().dataModel.views.ruleOutput);
}

export function getCogniteResourceAttributeView(): ViewReference {
  return toViewRef(getAppConfig().dataModel.views.resourceAttribute);
}

export function getCogniteAssignedRuleTargetView(): ViewReference {
  return toViewRef(getAppConfig().dataModel.views.assignedRuleTarget);
}

/**
 * Platform edge type references (kept in code per plan §4 Group D1).
 */
export function getReferencesCogniteRule() {
  return { space: getSharedSpace(), externalId: "referencesCogniteRule" };
}

export function getReferencesCogniteRuleOutput() {
  return { space: getSharedSpace(), externalId: "referencesCogniteRuleOutput" };
}

export function getReferencesCogniteRuleSet() {
  return { space: getSharedSpace(), externalId: "referencesCogniteRuleSet" };
}

export function getReferencesCogniteResourceAttribute() {
  return { space: getSharedSpace(), externalId: "referencesCogniteResourceAttribute" };
}
