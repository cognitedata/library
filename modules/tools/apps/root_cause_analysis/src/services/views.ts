import type { ViewReference } from '@cognite/sdk';

/**
 * CDF data model view references used by the app.
 *
 * Targeted to Cognite Core (`cdf_cdm`) plus IDM notifications and work orders
 * (`cdf_idm`) for Valhall. Asset/file/time-series instances live in
 * `valhall-assets`, `valhall-files`, and `valhall-tags`; notification and
 * work-order instance spaces are deployment-specific.
 * Swap entries here to retarget other spaces or data models without renaming call sites.
 *
 * Asset intake search targets are configured in `cdfViews.ts`.
 */

export type ViewRef = ViewReference;

export const VIEWS = {
  asset: {
    type: 'view',
    space: 'cdf_cdm',
    externalId: 'CogniteAsset',
    version: 'v1',
  },
  equipment: {
    // Valhall equipment-like children are CogniteAsset nodes.
    type: 'view',
    space: 'cdf_cdm',
    externalId: 'CogniteAsset',
    version: 'v1',
  },
  file: {
    type: 'view',
    space: 'cdf_cdm',
    externalId: 'CogniteFile',
    version: 'v1',
  },
  fileCategory: {
    type: 'view',
    space: 'cdf_cdm',
    externalId: 'CogniteFileCategory',
    version: 'v1',
  },
  timeSeries: {
    type: 'view',
    space: 'cdf_cdm',
    externalId: 'CogniteTimeSeries',
    version: 'v1',
  },
  notification: {
    type: 'view',
    space: 'cdf_idm',
    externalId: 'CogniteNotification',
    version: 'v1',
  },
  workOrder: {
    type: 'view',
    space: 'cdf_idm',
    externalId: 'CogniteMaintenanceOrder',
    version: 'v1',
  },
} as const satisfies Record<string, ViewRef>;

export type ViewKey = keyof typeof VIEWS;

/** View reference accepted by instances.search / list / retrieve. */
export type DmsViewSource = ViewRef;

export function toDmsViewSource(
  view: Pick<ViewRef, 'space' | 'externalId' | 'version'>,
): ViewRef {
  return {
    type: 'view',
    space: view.space,
    externalId: view.externalId,
    version: view.version,
  };
}

export function getViewPropertyKey(view: ViewRef): string {
  return `${view.externalId}/${view.version}`;
}
