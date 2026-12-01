/**
 * CDF view definitions for canvas FDM cards and preview metadata.
 *
 * Targeted to Cognite Core (`cdf_cdm`) for assets/files/time series,
 * plus IDM `CogniteNotification` and `CogniteMaintenanceOrder` (`cdf_idm`).
 * Related equipment is a CogniteAsset parent-equals (children) hop. Swap view
 * spaces/externalIds here when retargeting.
 */

import type { EntityBadgeVariant } from '@/services/sourceRefBadgeStyles';
import { VIEWS } from '@/services/views';

/** Property keys to surface on industrial canvas FDM cards for a view. */
export interface CdfViewCanvasDisplay {
  displayProperties: readonly string[];
}

/** Property keys used by asset intake search for a view. */
export interface CdfViewSearchDisplay {
  /** Properties passed to instances.search (omit to search all indexed fields). */
  searchProperties?: readonly string[];
  /** View properties tried in order for the result display name. */
  displayNameProperties: readonly string[];
  /** View property used for the result description (defaults to empty string). */
  descriptionProperty?: string;
}

/** Configuration for a view participating in asset intake search. */
export interface AssetSearchViewConfig {
  readonly view: Pick<CdfViewDefinition, 'type' | 'space' | 'externalId' | 'version'>;
  readonly searchProperties?: readonly string[];
  readonly displayNameProperties: readonly string[];
  readonly descriptionProperty?: string;
}

/** Property keys to surface in asset/equipment preview panels. */
export interface CdfViewPreviewDisplay {
  /**
 * Whitelist of property keys to show. `null` shows all scalar properties and
 * non-empty arrays of scalars (e.g. aliases). Other non-scalar values are excluded.
   */
  displayProperties: readonly string[] | null;
}

/** Icon key for instance preview side panels. */
export type PreviewIconKey = 'notification' | 'workOrder';

/** Property keys to show first in notification / work-order preview panels. */
export interface CdfViewInstancePreviewDisplay {
  priorityProperties: readonly string[];
  description: string;
  icon: PreviewIconKey;
  titleProperty: string;
  statusProperty?: string;
  storageKey: string;
}

/** Preview config required by GenericInstancePreviewPanel. */
export type InstancePreviewConfig = CdfViewInstancePreviewDisplay;

/** Intake starting-point field mapping for notification-like views. */
export interface CdfViewIntakeDisplay {
  /** View properties tried in order for the problem-description date line. */
  dateProperties: readonly string[];
  /** Label for the date line in intake problem description copy. */
  dateLabel: string;
}

/** Registry key for intake search results and selection chips. */
export type IntakeSelectionKind = 'notification' | 'asset' | 'incident';

/** Badge variant for intake selection chips. */
export type IntakeSelectionBadgeVariant = EntityBadgeVariant;

/** Property bag used to build intake chip label/detail/subDetail lines. */
export type IntakeSelectionFields = Record<string, unknown> & {
  externalId: string;
};

export interface IntakeSelectionFormatContext {
  fullWidth?: boolean;
}

export type FormatIntakeSelectionField = (
  fields: IntakeSelectionFields,
  context: IntakeSelectionFormatContext,
) => string | undefined;

/** Display metadata for intake search sections and selection chips. */
export interface CdfViewIntakeSelectionDisplay {
  kind: IntakeSelectionKind;
  badgeVariant: IntakeSelectionBadgeVariant;
  /** Accessible label for the chip clear action. */
  clearLabel: string;
  /** Section heading in unified intake search results. */
  searchSectionLabel: string;
  /** Fields tried in order for the chip title line. */
  displayLabelProperties: readonly string[];
  /** Fallback detail field when {@link formatDetail} is omitted or returns undefined. */
  detailProperty?: string;
  /** Override the second chip line (defaults to {@link detailProperty} / externalId). */
  formatDetail?: FormatIntakeSelectionField;
  /** Optional third chip line (e.g. incident number + severity). */
  formatSubDetail?: FormatIntakeSelectionField;
}

function readTrimmedString(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function formatAssetChipDetail(
  fields: IntakeSelectionFields,
  context: IntakeSelectionFormatContext,
): string | undefined {
  const description = readTrimmedString(fields.description);
  const name = readTrimmedString(fields.name);
  if (context.fullWidth && description && description !== name) {
    return description;
  }
  return fields.externalId;
}

function formatAssetChipSubDetail(
  fields: IntakeSelectionFields,
  context: IntakeSelectionFormatContext,
): string | undefined {
  const description = readTrimmedString(fields.description);
  const name = readTrimmedString(fields.name);
  if (context.fullWidth && description && description !== name) {
    return fields.externalId;
  }
  return undefined;
}

function formatIncidentSubDetail(
  fields: IntakeSelectionFields,
  _context: IntakeSelectionFormatContext,
): string | undefined {
  const parts = [
    readTrimmedString(fields.num) ?? readTrimmedString(fields.incidentNumber),
    readTrimmedString(fields.severity),
  ].filter((part): part is string => part !== undefined);
  return parts.length > 0 ? parts.join(' · ') : undefined;
}

export interface CdfViewDefinition {
  type: 'view';
  space: string;
  externalId: string;
  version: string;
  /** Singular label for UI copy and error messages (e.g. "Asset", "Equipment"). */
  entityLabel?: string;
  canvas?: CdfViewCanvasDisplay;
  preview?: CdfViewPreviewDisplay;
  instancePreview?: CdfViewInstancePreviewDisplay;
  /** Direct-relation properties linking instances to assets (for timeline queries). */
  assetRelations?: readonly NotificationAssetRelation[];
  /** Asset intake search field mapping for this view. */
  search?: CdfViewSearchDisplay;
  /** Intake starting-point copy and property mapping. */
  intake?: CdfViewIntakeDisplay;
  /** Intake search section and selection chip display. */
  intakeSelection?: CdfViewIntakeSelectionDisplay;
  /**
   * Logical key when this view is used for data-retrieval instance fetch/enrich
   * ({@link resolveViewForInstanceKind}).
   *
   * Set on views included in `INSTANCE_RETRIEVAL_VIEWS`. Must match `instanceKind` on
   * the corresponding `DATA_RETRIEVAL_REF_RESOURCE_DEFS` row when registry-driven.
   * Each value must be unique across that list.
   *
   * @example 'file' | 'timeSeries' | 'workOrder' | 'notification'
   */
  instanceKind?: string;
}

/** Views used for related-asset intake previews with required display metadata. */
export interface RelatedInstanceViewDefinition extends CdfViewDefinition {
  entityLabel: string;
  preview: CdfViewPreviewDisplay;
}

/** How an asset link is stored on a notification or work-order view. */
export interface NotificationAssetRelation {
  readonly property: string;
  readonly cardinality: 'single' | 'list';
  /** Which investigation refs to match against this property. */
  readonly refSource: 'primaryAsset' | 'relatedEquipment';
}

/** Maintenance notifications shown on the notification timeline and in data retrieval. */
export const NOTIFICATION_VIEW = {
  type: 'view' as const,
  instanceKind: 'notification' as const,
  space: VIEWS.notification.space,
  externalId: VIEWS.notification.externalId,
  version: VIEWS.notification.version,
  canvas: {
    displayProperties: [
      'name',
      'description',
      'asset',
      'startTime',
      'endTime',
      'scheduledStartTime',
    ],
  },
  instancePreview: {
    priorityProperties: [
      'name',
      'description',
      'startTime',
      'endTime',
      'scheduledStartTime',
      'asset',
    ],
    description: 'Notification',
    icon: 'notification',
    titleProperty: 'name',
    storageKey: 'notificationPreviewPanelWidth',
  },
  /** CogniteNotification links via singular `asset` — filter with equals. */
  assetRelations: [{ property: 'asset', cardinality: 'single', refSource: 'primaryAsset' }],
  intake: {
    dateProperties: ['startTime', 'endTime', 'scheduledStartTime'],
    dateLabel: 'Start time',
  },
  intakeSelection: {
    kind: 'notification',
    badgeVariant: 'notification',
    clearLabel: 'Clear selected notification',
    searchSectionLabel: 'Notifications',
    displayLabelProperties: ['name', 'description'],
    detailProperty: 'externalId',
  },
} as const satisfies CdfViewDefinition;

export const ASSET_VIEW = {
  type: 'view' as const,
  space: VIEWS.asset.space,
  externalId: VIEWS.asset.externalId,
  version: VIEWS.asset.version,
  entityLabel: 'Asset',
  canvas: {
    displayProperties: [
      'name',
      'description',
      'parent',
      'root',
      'path',
      'pathLastUpdatedTime',
    ],
  },
  preview: {
    displayProperties: null,
  },
  search: {
    searchProperties: ['name', 'description'],
    displayNameProperties: ['name'],
    descriptionProperty: 'description',
  },
  intakeSelection: {
    kind: 'asset',
    badgeVariant: 'asset',
    clearLabel: 'Clear selected asset',
    searchSectionLabel: 'Assets',
    displayLabelProperties: ['name'],
    detailProperty: 'externalId',
    formatDetail: formatAssetChipDetail,
    formatSubDetail: formatAssetChipSubDetail,
  },
} as const satisfies RelatedInstanceViewDefinition;

export const EQUIPMENT_VIEW = {
  type: 'view' as const,
  space: VIEWS.equipment.space,
  externalId: VIEWS.equipment.externalId,
  version: VIEWS.equipment.version,
  entityLabel: 'Equipment',
  canvas: {
    displayProperties: [
      'name',
      'description',
      'path',
    ],
  },
  preview: {
    displayProperties: null,
  },
} as const satisfies RelatedInstanceViewDefinition;

export type RelatedAssetInstanceType = 'asset' | 'equipment';

export const RELATED_ASSET_VIEWS: Record<
  RelatedAssetInstanceType,
  RelatedInstanceViewDefinition
> = {
  asset: ASSET_VIEW,
  equipment: EQUIPMENT_VIEW,
};

export function getRelatedAssetView(type: RelatedAssetInstanceType): RelatedInstanceViewDefinition {
  return RELATED_ASSET_VIEWS[type];
}

/**
 * Equipment-like tags are CogniteAsset children in the shipped Cognite Core mapping. The equipment role
 * keeps its UI label while resolving through the asset view.
 */
export const EQUIPMENT_TAG_VIEW = EQUIPMENT_VIEW;

export const COGNITE_FILE_VIEW = {
  type: 'view' as const,
  space: VIEWS.file.space,
  externalId: VIEWS.file.externalId,
  version: VIEWS.file.version,
} as const satisfies CdfViewDefinition;

export const FILE_CATEGORY_VIEW = {
  type: 'view' as const,
  space: VIEWS.fileCategory.space,
  externalId: VIEWS.fileCategory.externalId,
  version: VIEWS.fileCategory.version,
} as const satisfies CdfViewDefinition;

export const FILE_VIEW = {
  type: 'view' as const,
  instanceKind: 'file' as const,
  space: VIEWS.file.space,
  externalId: VIEWS.file.externalId,
  version: VIEWS.file.version,
  canvas: {
    displayProperties: [
      'name',
      'description',
      'assets',
      'mimeType',
      'uploadedTime',
    ],
  },
} as const satisfies CdfViewDefinition;

export const TIMESERIES_VIEW = {
  type: 'view' as const,
  instanceKind: 'timeSeries' as const,
  space: VIEWS.timeSeries.space,
  externalId: VIEWS.timeSeries.externalId,
  version: VIEWS.timeSeries.version,
  canvas: {
    displayProperties: ['name', 'description', 'type', 'isStep', 'assets'],
  },
} as const satisfies CdfViewDefinition;

export const WORK_ORDER_VIEW = {
  type: 'view' as const,
  instanceKind: 'workOrder' as const,
  space: VIEWS.workOrder.space,
  externalId: VIEWS.workOrder.externalId,
  version: VIEWS.workOrder.version,
  canvas: {
    displayProperties: [
      'name',
      'description',
      'assets',
      'startTime',
      'endTime',
      'scheduledStartTime',
    ],
  },
  instancePreview: {
    priorityProperties: [
      'name',
      'description',
      'startTime',
      'endTime',
      'scheduledStartTime',
      'assets',
    ],
    description: 'Work order',
    icon: 'workOrder',
    titleProperty: 'name',
    storageKey: 'workOrderPreviewPanelWidth',
  },
  /** CogniteMaintenanceOrder links via list `assets` — filter with containsAny. */
  assetRelations: [{ property: 'assets', cardinality: 'list', refSource: 'primaryAsset' }],
} as const satisfies CdfViewDefinition;

const INSTANCE_RETRIEVAL_VIEWS = [
  FILE_VIEW,
  TIMESERIES_VIEW,
  WORK_ORDER_VIEW,
  NOTIFICATION_VIEW,
] as const satisfies readonly (CdfViewDefinition & { instanceKind: string })[];

export type InstanceKind = (typeof INSTANCE_RETRIEVAL_VIEWS)[number]['instanceKind'];

export function resolveViewForInstanceKind(
  kind: InstanceKind,
): (typeof INSTANCE_RETRIEVAL_VIEWS)[number] {
  const view = INSTANCE_RETRIEVAL_VIEWS.find((candidate) => candidate.instanceKind === kind);
  if (!view) {
    throw new Error(`No CDF view configured for instance kind: ${kind}`);
  }
  return view;
}

export const INCIDENT_VIEW = {
  type: 'view' as const,
  space: '__unused__',
  externalId: 'Incident',
  version: 'v1',
  canvas: { displayProperties: ['name', 'description'] },
  intakeSelection: {
    kind: 'incident',
    badgeVariant: 'incident',
    clearLabel: 'Clear selected incident',
    searchSectionLabel: 'Incidents',
    displayLabelProperties: ['name', 'title', 'description'],
    detailProperty: 'externalId',
    formatSubDetail: formatIncidentSubDetail,
  },
} as const satisfies CdfViewDefinition;

export const LIMS_SAMPLE_POINT_VIEW = {
  type: 'view' as const,
  space: '__unused__',
  externalId: 'LimsSamplePoint',
  version: 'v1',
  canvas: { displayProperties: ['name', 'description'] },
} as const satisfies CdfViewDefinition;

export const LIMS_RESULT_VIEW = {
  type: 'view' as const,
  space: '__unused__',
  externalId: 'LimsResult',
  version: 'v1',
  canvas: { displayProperties: ['name', 'description', 'value'] },
} as const satisfies CdfViewDefinition;

const CANVAS_CONFIGURED_VIEWS = [
  NOTIFICATION_VIEW,
  ASSET_VIEW,
  EQUIPMENT_VIEW,
  FILE_VIEW,
  TIMESERIES_VIEW,
  WORK_ORDER_VIEW,
  INCIDENT_VIEW,
  LIMS_SAMPLE_POINT_VIEW,
  LIMS_RESULT_VIEW,
] as const satisfies readonly CdfViewDefinition[];

const PREVIEW_CONFIGURED_VIEWS = [
  ASSET_VIEW,
  EQUIPMENT_VIEW,
] as const satisfies readonly CdfViewDefinition[];

export function getCanvasDisplayProperties(
  viewSpace: string,
  viewExternalId: string,
  viewVersion: string,
): readonly string[] | undefined {
  const match = CANVAS_CONFIGURED_VIEWS.find(
    (view) =>
      view.space === viewSpace &&
      view.externalId === viewExternalId &&
      view.version === viewVersion,
  );
  if (!match || !('canvas' in match)) return undefined;
  return match.canvas?.displayProperties;
}

export function getPreviewDisplayProperties(
  viewSpace: string,
  viewExternalId: string,
  viewVersion: string,
): readonly string[] | null | undefined {
  const match = PREVIEW_CONFIGURED_VIEWS.find(
    (view) =>
      view.space === viewSpace &&
      view.externalId === viewExternalId &&
      view.version === viewVersion,
  );
  if (!match?.preview) return undefined;
  return match.preview.displayProperties;
}

export function getPreviewDisplayPropertiesForView(
  view: Pick<CdfViewDefinition, 'space' | 'externalId' | 'version'>,
): readonly string[] | null | undefined {
  return getPreviewDisplayProperties(view.space, view.externalId, view.version);
}

type InstancePreviewConfiguredView = CdfViewDefinition & {
  instanceKind: string;
  instancePreview: CdfViewInstancePreviewDisplay;
};

const INSTANCE_PREVIEW_VIEWS = [
  NOTIFICATION_VIEW,
  WORK_ORDER_VIEW,
] as const satisfies readonly InstancePreviewConfiguredView[];

export type InstancePreviewViewKind = (typeof INSTANCE_PREVIEW_VIEWS)[number]['instanceKind'];

function resolveInstancePreviewViewForKind(
  kind: InstancePreviewViewKind,
): (typeof INSTANCE_PREVIEW_VIEWS)[number] {
  const view = INSTANCE_PREVIEW_VIEWS.find((candidate) => candidate.instanceKind === kind);
  if (!view) {
    throw new Error(`No instance preview view configured for kind: ${kind}`);
  }
  return view;
}

export function getPreviewConfig(
  view: Pick<CdfViewDefinition, 'instancePreview'>,
): InstancePreviewConfig {
  const preview = view.instancePreview;
  if (!preview?.description || !preview.icon || !preview.titleProperty || !preview.storageKey) {
    throw new Error('View is missing instance preview configuration');
  }
  return preview;
}

export function getInstancePreviewConfigForView(
  viewSpace: string,
  viewExternalId: string,
  viewVersion: string,
): InstancePreviewConfig | undefined {
  const match = INSTANCE_PREVIEW_VIEWS.find(
    (view) =>
      view.space === viewSpace &&
      view.externalId === viewExternalId &&
      view.version === viewVersion,
  );
  return match?.instancePreview ? getPreviewConfig(match) : undefined;
}

/** Instance preview metadata for notification / work-order evidence tabs. */
export function getInstancePreviewConfigForKind(
  kind: InstancePreviewViewKind,
): InstancePreviewConfig {
  return getPreviewConfig(resolveInstancePreviewViewForKind(kind));
}

/** CDF view used to retrieve notification / work-order preview details. */
export function getInstancePreviewViewForKind(
  kind: InstancePreviewViewKind,
): (typeof INSTANCE_PREVIEW_VIEWS)[number] {
  return resolveInstancePreviewViewForKind(kind);
}

export function getNotificationIntakeDisplay(): CdfViewIntakeDisplay {
  const intake = NOTIFICATION_VIEW.intake;
  if (!intake) {
    throw new Error('NOTIFICATION_VIEW is missing intake configuration');
  }
  return intake;
}

type IntakeSelectionConfiguredView = CdfViewDefinition & {
  intakeSelection: CdfViewIntakeSelectionDisplay;
};

const INTAKE_SELECTION_CONFIGURED_VIEWS = [
  NOTIFICATION_VIEW,
  ASSET_VIEW,
  INCIDENT_VIEW,
] as const satisfies readonly IntakeSelectionConfiguredView[];

/** Intake selection kinds in unified search section order. */
export const INTAKE_SELECTION_KINDS = INTAKE_SELECTION_CONFIGURED_VIEWS.map(
  (view) => view.intakeSelection.kind,
) as readonly IntakeSelectionKind[];

export function getIntakeSelectionConfig(
  kind: IntakeSelectionKind,
): CdfViewIntakeSelectionDisplay {
  const match = INTAKE_SELECTION_CONFIGURED_VIEWS.find(
    (view) => view.intakeSelection.kind === kind,
  );
  if (!match) {
    throw new Error(`No intake selection config for kind: ${kind}`);
  }
  return match.intakeSelection;
}

type SearchConfiguredView = CdfViewDefinition & { search: CdfViewSearchDisplay };

function toAssetSearchViewConfig(view: SearchConfiguredView): AssetSearchViewConfig {
  return {
    view: {
      type: view.type,
      space: view.space,
      externalId: view.externalId,
      version: view.version,
    },
    searchProperties: view.search.searchProperties,
    displayNameProperties: view.search.displayNameProperties,
    descriptionProperty: view.search.descriptionProperty,
  };
}

const SEARCH_CONFIGURED_VIEWS = [ASSET_VIEW] as const satisfies readonly SearchConfiguredView[];

/**
 * Views queried during asset intake search (AND first, OR fallback).
 * Add `search` config on view definitions and include them in SEARCH_CONFIGURED_VIEWS.
 */
export const ASSET_SEARCH_VIEWS: readonly AssetSearchViewConfig[] = SEARCH_CONFIGURED_VIEWS.map(
  toAssetSearchViewConfig,
);
