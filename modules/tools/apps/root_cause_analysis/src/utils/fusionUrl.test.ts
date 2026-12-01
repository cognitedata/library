import { describe, expect, it } from 'vitest';

import {
  generateDmsFileFusionUrl,
  generateDmsInstanceFusionUrl,
  generateFilePreviewUrl,
} from './fusionUrl';

describe('generateFilePreviewUrl', () => {
  it('returns a URL containing the fileId', () => {
    const url = generateFilePreviewUrl(12345);
    expect(url).toContain('12345');
  });

  it('includes preview_instance hash fragment', () => {
    const url = generateFilePreviewUrl(12345);
    expect(url).toContain('preview_instance');
    expect(url).toContain('%22id%22%3A12345');
  });

  it('includes searchQuery fragment when fileName provided', () => {
    const url = generateFilePreviewUrl(12345, 'report.pdf');
    expect(url).toContain('searchQuery');
    expect(url).toContain('report.pdf');
  });

  it('does not include searchQuery fragment when no fileName', () => {
    const url = generateFilePreviewUrl(12345);
    expect(url).not.toContain('searchQuery');
  });

  it('handles string fileId by converting to number in URL', () => {
    const url = generateFilePreviewUrl('99999');
    expect(url).toContain('99999');
  });

  it('uses custom cluster and subdomain from options', () => {
    const url = generateFilePreviewUrl(1, undefined, {
      subdomain: 'myorg',
      project: 'myproject',
      cluster: 'eu-west-1.cognitedata.com',
    });
    expect(url).toContain('myorg.fusion.cognite.com');
    expect(url).toContain('myproject');
    expect(url).toContain('eu-west-1.cognitedata.com');
  });

  it('includes workspace when provided', () => {
    const url = generateFilePreviewUrl(1, undefined, {
      subdomain: 'org',
      project: 'proj',
      workspace: 'industrial-tools',
    });
    expect(url).toContain('workspace=industrial-tools');
  });
});

describe('generateDmsFileFusionUrl', () => {
  it('uses industrial-tools workspace for search links', () => {
    const url = generateDmsFileFusionUrl('ext', 'sp');
    expect(url).toContain('workspace=industrial-tools');
  });

  it('returns a URL containing the externalId', () => {
    const url = generateDmsFileFusionUrl('file-ext-001', 'sp-instance');
    expect(url).toContain('file-ext-001');
  });

  it('includes the instanceSpace in the path', () => {
    const url = generateDmsFileFusionUrl('file-ext-001', 'sp-instance');
    expect(url).toContain('sp-instance');
  });

  it('uses default viewSpace when not provided', () => {
    const url = generateDmsFileFusionUrl('ext', 'sp');
    expect(url).toContain('cdf_cdm');
  });

  it('uses custom viewSpace when provided', () => {
    const url = generateDmsFileFusionUrl('ext', 'sp', 'custom-space');
    expect(url).toContain('custom-space');
  });

  it('includes DMSFileView template in preview_instance fragment', () => {
    const url = generateDmsFileFusionUrl('ext', 'sp');
    expect(url).toContain('DMSFileView');
  });

  it('includes searchCategory in the fragment', () => {
    const url = generateDmsFileFusionUrl('ext', 'sp');
    expect(url).toContain('searchCategory');
  });

  it('uses custom options when provided', () => {
    const url = generateDmsFileFusionUrl('ext', 'sp', undefined, undefined, undefined, {
      subdomain: 'testorg',
      project: 'testproj',
    });
    expect(url).toContain('testorg.fusion.cognite.com');
    expect(url).toContain('testproj');
  });
});

describe('generateDmsInstanceFusionUrl', () => {
  it('builds a timeseries DMS search URL', () => {
    const url = generateDmsInstanceFusionUrl(
      'ts-001',
      'cdf_cdm',
      { space: 'cdf_cdm', version: 'v1', externalId: 'CogniteTimeSeries', type: 'view'},
      { searchSegment: 'timeseries', template: 'DMSTimeSeriesView', hashStyle: 'typedResource' },
    );

    expect(url).toContain('/search/timeseries/cdf_cdm/v1/CogniteTimeSeries/cdf_cdm/ts-001');
    expect(url).toContain('DMSTimeSeriesView');
  });

  it('builds asset DMS search URLs with typed-resource hash', () => {
    const url = generateDmsInstanceFusionUrl(
      'CXR-GCA-TRLR20',
      'cdf_cdm',
      { space: 'DMASH-ALL-ALL-DMD', version: '0_0_14', externalId: 'FunctionalLocation', type: 'view' },
      {
        searchSegment: 'asset',
        template: 'DMSAssetView',
        hashStyle: 'typedResource',
      },
      { workspace: 'flows' },
    );

    expect(url).toContain(
      '/search/asset/DMASH-ALL-ALL-DMD/0_0_14/FunctionalLocation/cdf_cdm/CXR-GCA-TRLR20',
    );
    expect(url).toContain('workspace=flows');
    expect(url).toMatch(/#searchQuery=.*&searchCategory=.*&preview_instance=/);
    expect(url).toContain('DMSAssetView');
  });

  it('builds notification DMS search URLs matching Fusion generic-view shape', () => {
    const externalId = 'notification-7de2d817-16be-43e2-9b0f-b334a7a4592e';
    const url = generateDmsInstanceFusionUrl(
      externalId,
      'sp_dm_trigger_test',
      { space: 'cdf_idm', version: 'v1', externalId: 'CogniteNotification', type: 'view' },
      {
        template: 'DMSGenericView',
        hashStyle: 'genericView',
      },
      { workspace: 'flows' },
    );

    expect(url).toContain(
      `/search/cdf_idm/v1/CogniteNotification/sp_dm_trigger_test/${externalId}`,
    );
    expect(url).not.toContain('/search/notification/');
    expect(url).toContain('workspace=flows');
    expect(url).toContain('DMSGenericView');
    expect(url).toMatch(/#preview_instance=.*&searchQuery=.*&searchCategory=/);
    expect(url).toContain(encodeURIComponent(`"${externalId}"`));
  });
});
