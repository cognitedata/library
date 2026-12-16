import {
  getCdmSpace,
  getCogniteAssetView,
  getCogniteFileView,
  getCogniteTimeSeriesView,
} from "@/utils/cdf/cdm-views";
import type { ViewReference } from "@/utils/cdf/index";

export type ResourceKind = "asset" | "timeseries" | "file";

/** The CDM view each resource kind is built on, read from the installed config node. */
export function getCdmBaseViews(): Readonly<Record<ResourceKind, ViewReference>> {
  return {
    asset: getCogniteAssetView(),
    timeseries: getCogniteTimeSeriesView(),
    file: getCogniteFileView(),
  };
}

/**
 * The resource kind a view is, from the view itself and every view it implements (any version).
 * Undefined when nothing in the chain is a CDM asset, time series or file view.
 */
export function kindFromViewChain(
  chain: ReadonlyArray<Pick<ViewReference, "space" | "externalId">>
): ResourceKind | undefined {
  const baseViews = getCdmBaseViews();
  const kindByView = new Map<string, ResourceKind>(
    (Object.entries(baseViews) as [ResourceKind, ViewReference][]).map(([kind, view]) => [
      `${view.space}:${view.externalId}`,
      kind,
    ])
  );
  for (const view of chain) {
    const kind = kindByView.get(`${view.space}:${view.externalId}`);
    if (kind) return kind;
  }
  return undefined;
}
void getCdmSpace;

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
