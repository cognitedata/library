import type { ViewReference } from "@/utils/cdf/index";

export type ResourceKind = "asset" | "timeseries" | "file";

/** The CDM view each resource kind is built on. */
export const CDM_BASE_VIEWS: Readonly<Record<ResourceKind, ViewReference>> = {
  asset: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
  timeseries: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
  file: { space: "cdf_cdm", externalId: "CogniteFile", version: "v1" },
};

const KIND_BY_CDM_VIEW = new Map<string, ResourceKind>(
  (Object.entries(CDM_BASE_VIEWS) as [ResourceKind, ViewReference][]).map(([kind, view]) => [
    `${view.space}:${view.externalId}`,
    kind,
  ])
);

/**
 * The resource kind a view is, from the view itself and every view it implements (any version).
 * Undefined when nothing in the chain is a CDM asset, time series or file view.
 */
export function kindFromViewChain(
  chain: ReadonlyArray<Pick<ViewReference, "space" | "externalId">>
): ResourceKind | undefined {
  for (const view of chain) {
    const kind = KIND_BY_CDM_VIEW.get(`${view.space}:${view.externalId}`);
    if (kind) return kind;
  }
  return undefined;
}

/**
 * The name test the app used before views were classified by what they implement. Still used when a
 * view's definition can't be read or names no CDM type. A name that says nothing counts as an asset
 * view: generic rule groups have always targeted assets.
 */
export function legacyKindFromViewName(viewName: string | undefined): ResourceKind {
  const lower = (viewName ?? "").toLowerCase();
  if (lower.includes("timeseries")) return "timeseries";
  return "asset";
}

/**
 * Whether a binding on a view of `viewKind` (or, unknown, named `viewName`) applies to a shape linked
 * to a resource of `resourceType`. A known kind only applies to that kind. An unknown kind goes by
 * the name: time series views apply to time series shapes, anything else to asset and file shapes
 * (as before), never to time series.
 */
export function isViewKindCompatible(
  viewKind: ResourceKind | undefined,
  viewName: string | undefined,
  resourceType: ResourceKind
): boolean {
  if (viewKind) return viewKind === resourceType;
  return legacyKindFromViewName(viewName) === "timeseries"
    ? resourceType === "timeseries"
    : resourceType !== "timeseries";
}
