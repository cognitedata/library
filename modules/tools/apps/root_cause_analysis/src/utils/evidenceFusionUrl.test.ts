import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { getEvidencePreviewFusionUrl } from './evidenceFusionUrl';

import {
  ASSET_VIEW,
  EQUIPMENT_VIEW,
  NOTIFICATION_VIEW,
  TIMESERIES_VIEW,
  WORK_ORDER_VIEW,
} from '@/services/cdfViews';

describe(getEvidencePreviewFusionUrl.name, () => {
  beforeEach(() => {
    vi.stubGlobal('location', {
      hostname: 'test-org.fusion.cognite.com',
      pathname: '/test-project/apps',
      search: '',
    });
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('returns null when the page is not served from Fusion', () => {
    vi.stubGlobal('location', { hostname: 'localhost', pathname: '/', search: '' });

    expect(
      getEvidencePreviewFusionUrl({
        kind: 'file',
        ref: { space: 'cdf_cdm', externalId: 'file-1', name: 'Manual' },
      }),
    ).toBeNull();
  });

  beforeEach(() => {
    vi.stubGlobal('location', {
      hostname: 'test-org.fusion.cognite.com',
      pathname: '/test-project/apps',
      search: '',
    });
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('returns null when the page is not served from Fusion', () => {
    vi.stubGlobal('location', { hostname: 'localhost', pathname: '/', search: '' });

    expect(
      getEvidencePreviewFusionUrl({
        kind: 'file',
        ref: { space: 'cdf_cdm', externalId: 'file-1', name: 'Manual' },
      }),
    ).toBeNull();
  });

  it('builds a DMS file fusion URL', () => {
    const url = getEvidencePreviewFusionUrl({
      kind: 'file',
      ref: { space: 'cdf_cdm', externalId: 'file-1', name: 'Manual' },
    });

    expect(url).toContain('file-1');
    expect(url).toContain('DMSFileView');
    expect(url).toContain('/search/file/');
  });

  it('builds a related asset fusion URL with generic-view hash', () => {
    const externalId = 'CXR-GCA-TRLR20';
    const url = getEvidencePreviewFusionUrl({
      kind: 'relatedAsset',
      ref: {
        space: 'cdf_cdm',
        externalId,
        name: 'Trailer 20',
        type: 'asset',
      },
    });

    expect(url).toContain(
      `/search/${ASSET_VIEW.space}/${ASSET_VIEW.version}/${ASSET_VIEW.externalId}/cdf_cdm/${externalId}`,
    );
    expect(url).not.toContain('/search/asset/');
    expect(url).toContain('DMSGenericView');
    expect(url).toMatch(/#preview_instance=.*&searchQuery=.*&searchCategory=/);
    expect(url).toContain(encodeURIComponent(`"${externalId}"`));
  });

  it('builds a notification fusion URL matching Fusion generic-view shape', () => {
    const externalId = 'notification-7de2d817-16be-43e2-9b0f-b334a7a4592e';
    const url = getEvidencePreviewFusionUrl({
      kind: 'notification',
      ref: {
        space: 'sp_dm_trigger_test',
        externalId,
        name: 'Test notification',
      },
    });

    expect(url).toContain(
      `/search/${NOTIFICATION_VIEW.space}/${NOTIFICATION_VIEW.version}/${NOTIFICATION_VIEW.externalId}/sp_dm_trigger_test/${externalId}`,
    );
    expect(url).not.toContain('/search/notification/');
    expect(url).toContain('DMSGenericView');
    expect(url).toMatch(/#preview_instance=.*&searchQuery=.*&searchCategory=/);
    expect(url).toContain(encodeURIComponent(`"${externalId}"`));
  });

  it('builds a work order fusion URL with generic-view shape', () => {
    const url = getEvidencePreviewFusionUrl({
      kind: 'workOrder',
      ref: { space: 'cdf_cdm', externalId: 'wo-1', name: 'PM02 order' },
    });

    expect(url).toContain(
      `/search/${WORK_ORDER_VIEW.space}/${WORK_ORDER_VIEW.version}/${WORK_ORDER_VIEW.externalId}/cdf_cdm/wo-1`,
    );
    expect(url).not.toContain('/search/workorder/');
    expect(url).toContain('DMSGenericView');
    expect(url).toMatch(/#preview_instance=.*&searchQuery=.*&searchCategory=/);
  });

  it('builds a time series fusion URL with generic-view hash', () => {
    const externalId = 'ts-1';
    const url = getEvidencePreviewFusionUrl({
      kind: 'timeSeries',
      ref: { space: 'OPI-CRC-ALL-DAT', externalId, name: 'Pressure' },
    });

    expect(url).toContain(
      `/search/${TIMESERIES_VIEW.space}/${TIMESERIES_VIEW.version}/${TIMESERIES_VIEW.externalId}/OPI-CRC-ALL-DAT/${externalId}`,
    );
    expect(url).not.toContain('/search/timeseries/');
    expect(url).toContain('DMSGenericView');
    expect(url).toMatch(/#preview_instance=.*&searchQuery=.*&searchCategory=/);
  });

  it('builds equipment related-asset fusion URLs', () => {
    const url = getEvidencePreviewFusionUrl({
      kind: 'relatedAsset',
      ref: {
        space: 'cdf_cdm',
        externalId: 'eq-1',
        name: 'Pump',
        type: 'equipment',
      },
    });

    expect(url).toContain(
      `/search/${EQUIPMENT_VIEW.space}/${EQUIPMENT_VIEW.version}/${EQUIPMENT_VIEW.externalId}/cdf_cdm/eq-1`,
    );
    expect(url).toContain('DMSGenericView');
  });

  it('returns null for unsupported preview kinds', () => {
    expect(
      getEvidencePreviewFusionUrl({
        kind: 'unsupported' as 'file',
        ref: { space: 'cdf_cdm', externalId: 'item-1' },
      }),
    ).toBeNull();
  });

  it('returns null when ref identifiers are missing', () => {
    expect(
      getEvidencePreviewFusionUrl({
        kind: 'file',
        ref: { space: '', externalId: 'file-1' },
      }),
    ).toBeNull();
  });
});
