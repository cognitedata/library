import { afterEach, describe, expect, it, vi } from 'vitest';

import {
  generateDmsFileFusionUrl,
  generateDmsInstanceFusionUrl,
  generateFilePreviewUrl,
} from './fusionUrl';

const FUSION = { subdomain: 'test-org', project: 'test-project' };

function setLocation(location: { hostname: string; pathname: string; search: string }): void {
  vi.stubGlobal('location', location);
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('without a Fusion org', () => {
  it('builds no link when the page is not served from Fusion and no org is given', () => {
    expect(generateFilePreviewUrl(12345)).toBeNull();
    expect(generateDmsFileFusionUrl('ext', 'sp')).toBeNull();
    expect(
      generateDmsInstanceFusionUrl(
        'ts-001',
        'sp',
        { space: 'cdf_cdm', version: 'v1', externalId: 'CogniteTimeSeries', type: 'view' },
        { template: 'DMSGenericView', hashStyle: 'genericView' },
      ),
    ).toBeNull();
  });

  it('builds no link when only the org is given', () => {
    expect(generateFilePreviewUrl(1, undefined, { subdomain: 'test-org' })).toBeNull();
  });

  it('does not add a cluster parameter when none is known', () => {
    const url = generateFilePreviewUrl(1, undefined, FUSION);
    expect(url).not.toContain('cluster=');
  });
});

describe('inside Fusion', () => {
  it('takes org, project and cluster from the Fusion URL', () => {
    setLocation({
      hostname: 'test-org.fusion.cognite.com',
      pathname: '/test-project/apps',
      search: '?cluster=test-cluster.cognitedata.com',
    });

    const url = generateFilePreviewUrl(7);

    expect(url).toContain('https://test-org.fusion.cognite.com/test-project/search/file/7');
    expect(url).toContain('cluster=test-cluster.cognitedata.com');
  });
});

describe('generateFilePreviewUrl', () => {
  it('returns a URL containing the fileId', () => {
    const url = generateFilePreviewUrl(12345, undefined, FUSION);
    expect(url).toContain('12345');
  });

  it('includes preview_instance hash fragment', () => {
    const url = generateFilePreviewUrl(12345, undefined, FUSION);
    expect(url).toContain('preview_instance');
    expect(url).toContain('%22id%22%3A12345');
  });

  it('includes searchQuery fragment when fileName provided', () => {
    const url = generateFilePreviewUrl(12345, 'report.pdf', FUSION);
    expect(url).toContain('searchQuery');
    expect(url).toContain('report.pdf');
  });

  it('does not include searchQuery fragment when no fileName', () => {
    const url = generateFilePreviewUrl(12345, undefined, FUSION);
    expect(url).not.toContain('searchQuery');
  });

  it('handles string fileId by converting to number in URL', () => {
    const url = generateFilePreviewUrl('99999', undefined, FUSION);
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
    const url = generateFilePreviewUrl(1, undefined, { ...FUSION, workspace: 'industrial-tools' });
    expect(url).toContain('workspace=industrial-tools');
  });
});

describe('generateDmsFileFusionUrl', () => {
  const file = (
    externalId: string,
    space: string,
    viewSpace?: string,
  ): string | null =>
    generateDmsFileFusionUrl(externalId, space, viewSpace, undefined, undefined, FUSION);

  it('uses industrial-tools workspace for search links', () => {
    expect(file('ext', 'sp')).toContain('workspace=industrial-tools');
  });

  it('returns a URL containing the externalId', () => {
    expect(file('file-ext-001', 'sp-instance')).toContain('file-ext-001');
  });

  it('includes the instanceSpace in the path', () => {
    expect(file('file-ext-001', 'sp-instance')).toContain('sp-instance');
  });

  it('uses default viewSpace when not provided', () => {
    expect(file('ext', 'sp')).toContain('cdf_cdm');
  });

  it('uses custom viewSpace when provided', () => {
    expect(file('ext', 'sp', 'custom-space')).toContain('custom-space');
  });

  it('includes DMSFileView template in preview_instance fragment', () => {
    expect(file('ext', 'sp')).toContain('DMSFileView');
  });

  it('includes searchCategory in the fragment', () => {
    expect(file('ext', 'sp')).toContain('searchCategory');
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
      { space: 'cdf_cdm', version: 'v1', externalId: 'CogniteTimeSeries', type: 'view' },
      { searchSegment: 'timeseries', template: 'DMSTimeSeriesView', hashStyle: 'typedResource' },
      FUSION,
    );

    expect(url).toContain('/search/timeseries/cdf_cdm/v1/CogniteTimeSeries/cdf_cdm/ts-001');
    expect(url).toContain('DMSTimeSeriesView');
  });

  it('builds asset DMS search URLs with typed-resource hash', () => {
    const url = generateDmsInstanceFusionUrl(
      'test-asset-001',
      'cdf_cdm',
      { space: 'test-space', version: '0_0_14', externalId: 'FunctionalLocation', type: 'view' },
      {
        searchSegment: 'asset',
        template: 'DMSAssetView',
        hashStyle: 'typedResource',
      },
      { ...FUSION, workspace: 'flows' },
    );

    expect(url).toContain(
      '/search/asset/test-space/0_0_14/FunctionalLocation/cdf_cdm/test-asset-001',
    );
    expect(url).toContain('workspace=flows');
    expect(url).toMatch(/#searchQuery=.*&searchCategory=.*&preview_instance=/);
    expect(url).toContain('DMSAssetView');
  });

  it('builds notification DMS search URLs matching Fusion generic-view shape', () => {
    const externalId = 'notification-7de2d817-16be-43e2-9b0f-b334a7a4592e';
    const url = generateDmsInstanceFusionUrl(
      externalId,
      'test-space',
      { space: 'cdf_idm', version: 'v1', externalId: 'CogniteNotification', type: 'view' },
      {
        template: 'DMSGenericView',
        hashStyle: 'genericView',
      },
      { ...FUSION, workspace: 'flows' },
    );

    expect(url).toContain(`/search/cdf_idm/v1/CogniteNotification/test-space/${externalId}`);
    expect(url).not.toContain('/search/notification/');
    expect(url).toContain('workspace=flows');
    expect(url).toContain('DMSGenericView');
    expect(url).toMatch(/#preview_instance=.*&searchQuery=.*&searchCategory=/);
    expect(url).toContain(encodeURIComponent(`"${externalId}"`));
  });
});
