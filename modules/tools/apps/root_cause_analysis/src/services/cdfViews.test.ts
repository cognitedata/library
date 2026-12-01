import { describe, expect, it } from 'vitest';

import {
  ASSET_SEARCH_VIEWS,
  ASSET_VIEW,
  EQUIPMENT_VIEW,
  getIntakeSelectionConfig,
  getInstancePreviewConfigForKind,
  getInstancePreviewConfigForView,
  getInstancePreviewViewForKind,
  getPreviewConfig,
  getPreviewDisplayProperties,
  getPreviewDisplayPropertiesForView,
  getRelatedAssetView,
  INTAKE_SELECTION_KINDS,
  NOTIFICATION_VIEW,
  RELATED_ASSET_VIEWS,
  resolveViewForInstanceKind,
  WORK_ORDER_VIEW,
  type InstanceKind,
} from './cdfViews';
import { VIEWS } from './views';


describe(getPreviewDisplayProperties.name, () => {
  it('returns preview config for CogniteAsset (primary)', () => {
    expect(
      getPreviewDisplayProperties(ASSET_VIEW.space, ASSET_VIEW.externalId, ASSET_VIEW.version),
    ).toBeNull();
  });

  it('returns preview config for CogniteAsset (related equipment)', () => {
    expect(
      getPreviewDisplayProperties(
        EQUIPMENT_VIEW.space,
        EQUIPMENT_VIEW.externalId,
        EQUIPMENT_VIEW.version,
      ),
    ).toBeNull();
  });

  it('returns undefined for unknown views', () => {
    expect(getPreviewDisplayProperties('cdf_cdm', 'UnknownView', 'v1')).toBeUndefined();
  });
});

describe(getRelatedAssetView.name, () => {
  it('maps related asset types to configured views', () => {
    expect(getRelatedAssetView('asset')).toBe(ASSET_VIEW);
    expect(getRelatedAssetView('equipment')).toBe(EQUIPMENT_VIEW);
  });

  it('exposes entity labels on related asset views', () => {
    expect(RELATED_ASSET_VIEWS.asset.entityLabel).toBe('Asset');
    expect(RELATED_ASSET_VIEWS.equipment.entityLabel).toBe('Equipment');
  });

  it('uses the asset view for Valhall equipment-like children', () => {
    expect(EQUIPMENT_VIEW.space).toBe(ASSET_VIEW.space);
    expect(EQUIPMENT_VIEW.externalId).toBe(ASSET_VIEW.externalId);
    expect(EQUIPMENT_VIEW.version).toBe(ASSET_VIEW.version);
  });
});

describe(getPreviewDisplayPropertiesForView.name, () => {
  it('returns preview config from a view definition', () => {
    expect(getPreviewDisplayPropertiesForView(EQUIPMENT_VIEW)).toBeNull();
  });
});

describe('ASSET_SEARCH_VIEWS', () => {
  it('derives asset intake search config from ASSET_VIEW', () => {
    expect(ASSET_SEARCH_VIEWS).toHaveLength(1);
    expect(ASSET_SEARCH_VIEWS[0]?.view).toEqual(VIEWS.asset);
    expect(ASSET_SEARCH_VIEWS[0]?.searchProperties).toEqual(ASSET_VIEW.search?.searchProperties);
    expect(ASSET_SEARCH_VIEWS[0]?.displayNameProperties).toEqual(
      ASSET_VIEW.search?.displayNameProperties,
    );
    expect(ASSET_SEARCH_VIEWS[0]?.descriptionProperty).toBe(ASSET_VIEW.search?.descriptionProperty);
  });
});

describe('notification and work order views', () => {
  it('targets CogniteNotification with single asset relation in cdf_idm', () => {
    expect(NOTIFICATION_VIEW).toMatchObject(VIEWS.notification);
    expect(NOTIFICATION_VIEW.externalId).toBe('CogniteNotification');
    expect(NOTIFICATION_VIEW.space).toBe('cdf_idm');
    expect(NOTIFICATION_VIEW.assetRelations).toEqual([
      { property: 'asset', cardinality: 'single', refSource: 'primaryAsset' },
    ]);
    expect(NOTIFICATION_VIEW.intake).toEqual({
      dateProperties: ['startTime', 'endTime', 'scheduledStartTime'],
      dateLabel: 'Start time',
    });
    expect(NOTIFICATION_VIEW.intakeSelection).toEqual({
      kind: 'notification',
      badgeVariant: 'notification',
      clearLabel: 'Clear selected notification',
      searchSectionLabel: 'Notifications',
      displayLabelProperties: ['name', 'description'],
      detailProperty: 'externalId',
    });
  });

  it('exposes instance preview config for notifications and work orders', () => {
    expect(getPreviewConfig(NOTIFICATION_VIEW).icon).toBe('notification');
    expect(
      getInstancePreviewConfigForView(
        NOTIFICATION_VIEW.space,
        NOTIFICATION_VIEW.externalId,
        NOTIFICATION_VIEW.version,
      )?.icon,
    ).toBe('notification');
    expect(getPreviewConfig(WORK_ORDER_VIEW).icon).toBe('workOrder');
    expect(
      getInstancePreviewConfigForView(
        WORK_ORDER_VIEW.space,
        WORK_ORDER_VIEW.externalId,
        WORK_ORDER_VIEW.version,
      )?.icon,
    ).toBe('workOrder');
  });

  it('links work orders via assets list relation in cdf_idm', () => {
    expect(WORK_ORDER_VIEW.externalId).toBe('CogniteMaintenanceOrder');
    expect(WORK_ORDER_VIEW.space).toBe('cdf_idm');
    expect(WORK_ORDER_VIEW.assetRelations).toEqual([
      { property: 'assets', cardinality: 'list', refSource: 'primaryAsset' },
    ]);
    expect(getInstancePreviewViewForKind('workOrder')).toBe(WORK_ORDER_VIEW);
    expect(getInstancePreviewConfigForKind('workOrder').icon).toBe('workOrder');
  });
});

describe('intake selection registry', () => {
  it('lists notification, asset, and incident kinds', () => {
    expect(INTAKE_SELECTION_KINDS).toEqual(['notification', 'asset', 'incident']);
  });

  it('exposes intake selection config derived from view definitions', () => {
    const assetConfig = getIntakeSelectionConfig('asset');
    expect(assetConfig.kind).toBe('asset');
    expect(assetConfig.displayLabelProperties).toEqual(
      ASSET_VIEW.intakeSelection?.displayLabelProperties,
    );
    expect(assetConfig.formatDetail).toBe(ASSET_VIEW.intakeSelection?.formatDetail);
    expect(getIntakeSelectionConfig('incident').badgeVariant).toBe('incident');
  });
});

const INSTANCE_KINDS = [
  'file',
  'timeSeries',
  'workOrder',
  'notification',
] as const satisfies readonly InstanceKind[];

describe(resolveViewForInstanceKind.name, () => {
  it('returns a view for every InstanceKind', () => {
    for (const kind of INSTANCE_KINDS) {
      const view = resolveViewForInstanceKind(kind);
      expect(view.instanceKind).toBe(kind);
      expect(view.space).toBeTruthy();
      expect(view.externalId).toBeTruthy();
      expect(view.version).toBeTruthy();
    }
  });

  it('maps file and time series to configured operational views', () => {
    expect(resolveViewForInstanceKind('file').externalId).toBe('CogniteFile');
    expect(resolveViewForInstanceKind('timeSeries').externalId).toBe('CogniteTimeSeries');
  });

  it('maps notification to CogniteNotification and work orders to CogniteMaintenanceOrder', () => {
    expect(resolveViewForInstanceKind('notification').externalId).toBe('CogniteNotification');
    expect(resolveViewForInstanceKind('workOrder').externalId).toBe('CogniteMaintenanceOrder');
  });
});
