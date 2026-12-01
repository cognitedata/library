import { describe, expect, it } from 'vitest';

import {
  CANVAS_INSTANCE_VIEW_ID,
  CANVAS_VIEW_ID,
  DEFAULT_CANVAS_CONFIG,
  getResourceConfigs,
  getViewKey,
  viewIdToSource,
} from './config';

describe('CANVAS_VIEW_ID', () => {
  it('has the correct space and externalId', () => {
    expect(CANVAS_VIEW_ID.space).toBe('cdf_industrial_canvas');
    expect(CANVAS_VIEW_ID.externalId).toBe('Canvas');
  });
});

describe('CANVAS_INSTANCE_VIEW_ID', () => {
  it('has the correct externalId', () => {
    expect(CANVAS_INSTANCE_VIEW_ID.externalId).toBe('FdmInstanceContainerReference');
  });
});

describe('getResourceConfigs', () => {
  it('returns a non-empty object', () => {
    const configs = getResourceConfigs();
    expect(Object.keys(configs).length).toBeGreaterThan(0);
  });

  it('each resource config has required fields', () => {
    const configs = getResourceConfigs();
    for (const config of Object.values(configs)) {
      expect(config).toHaveProperty('name');
      expect(config).toHaveProperty('displayName');
      expect(config).toHaveProperty('viewId');
      expect(config).toHaveProperty('properties');
    }
  });

  it('includes file resource type', () => {
    const configs = getResourceConfigs();
    expect(configs).toHaveProperty('file');
  });
});

describe('DEFAULT_CANVAS_CONFIG', () => {
  it('has the expected canvas space', () => {
    expect(DEFAULT_CANVAS_CONFIG.canvasSpaceCanvas).toBe('cdf_industrial_canvas');
  });

  it('has the expected container canvas', () => {
    expect(DEFAULT_CANVAS_CONFIG.canvasContainerCanvas).toBe('Canvas');
  });

  it('has all required fields', () => {
    expect(DEFAULT_CANVAS_CONFIG).toHaveProperty('canvasSpaceInstance');
    expect(DEFAULT_CANVAS_CONFIG).toHaveProperty('assetView');
    expect(DEFAULT_CANVAS_CONFIG).toHaveProperty('resourceViews');
  });

  it('resourceViews contains file and timeseries with full ViewIds', () => {
    expect(DEFAULT_CANVAS_CONFIG.resourceViews).toHaveProperty('file');
    expect(DEFAULT_CANVAS_CONFIG.resourceViews).toHaveProperty('timeseries');
    expect(DEFAULT_CANVAS_CONFIG.resourceViews.file).toHaveProperty('space');
    expect(DEFAULT_CANVAS_CONFIG.resourceViews.file).toHaveProperty('externalId');
    expect(DEFAULT_CANVAS_CONFIG.resourceViews.file).toHaveProperty('version');
  });
});

describe('viewIdToSource', () => {
  it('wraps viewId in the source structure', () => {
    const viewId = { space: 'sp', externalId: 'MyView', version: 'v1' };
    const result = viewIdToSource(viewId);
    expect(result.source.type).toBe('view');
    expect(result.source.space).toBe('sp');
    expect(result.source.externalId).toBe('MyView');
    expect(result.source.version).toBe('v1');
  });
});

describe('getViewKey', () => {
  it('returns externalId/version format', () => {
    const key = getViewKey({ space: 'sp', externalId: 'MyView', version: 'v2', type: 'view' });
    expect(key).toBe('MyView/v2');
  });
});
