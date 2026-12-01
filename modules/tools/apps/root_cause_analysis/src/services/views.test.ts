import { describe, expect, it } from 'vitest';

import { getViewPropertyKey, toDmsViewSource, VIEWS } from './views';

describe('views', () => {
  it('defines view references with DMS-compatible shape', () => {
    for (const view of Object.values(VIEWS)) {
      expect(view.type).toBe('view');
      expect(view.space).toBeTruthy();
      expect(view.externalId).toBeTruthy();
      expect(view.version).toBeTruthy();
    }
  });

  it('targets Cognite Core and IDM notification views for Valhall', () => {
    expect(VIEWS.asset).toMatchObject({
      space: 'cdf_cdm',
      externalId: 'CogniteAsset',
      version: 'v1',
    });
    expect(VIEWS.equipment).toMatchObject({
      space: 'cdf_cdm',
      externalId: 'CogniteAsset',
      version: 'v1',
    });
    expect(VIEWS.equipment).toEqual(VIEWS.asset);
    expect(VIEWS.file.externalId).toBe('CogniteFile');
    expect(VIEWS.timeSeries).toMatchObject({
      space: 'cdf_cdm',
      externalId: 'CogniteTimeSeries',
      version: 'v1',
    });
    expect(VIEWS.notification).toMatchObject({
      space: 'cdf_idm',
      externalId: 'CogniteNotification',
      version: 'v1',
    });
    expect(VIEWS.workOrder).toMatchObject({
      space: 'cdf_idm',
      externalId: 'CogniteMaintenanceOrder',
      version: 'v1',
    });
  });

  it('toDmsViewSource returns only DMS-compatible view fields', () => {
    expect(toDmsViewSource(VIEWS.asset)).toEqual(VIEWS.asset);
    expect(toDmsViewSource(VIEWS.equipment)).toEqual(VIEWS.equipment);
    expect(toDmsViewSource(VIEWS.equipment)).not.toHaveProperty('entityLabel');
    expect(toDmsViewSource(VIEWS.equipment)).not.toHaveProperty('preview');
  });

  it('getViewPropertyKey formats externalId/version', () => {
    expect(getViewPropertyKey(VIEWS.asset)).toBe('CogniteAsset/v1');
  });
});
