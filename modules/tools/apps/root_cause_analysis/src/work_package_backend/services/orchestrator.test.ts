import type { CogniteClient } from '@cognite/sdk';
import { describe, expect, it, vi } from 'vitest';

import { generateWorkPackageDirect } from './orchestrator';


vi.mock('./canvas-builder', () => ({
  createCanvasFromResources: vi.fn().mockResolvedValue('canvas-001'),
  extractClusterFromUrl: vi.fn().mockReturnValue('westeurope-1'),
  generateCanvasLink: vi.fn().mockReturnValue('https://fusion.cognite.com/canvas/canvas-001'),
  validateCanvasCreation: vi.fn().mockResolvedValue({ success: true, errors: [] }),
}));

vi.mock('./resources', () => ({
  getAllAssetResources: vi.fn().mockResolvedValue({
    file: [],
    timeSeries: [],
  }),
}));

vi.mock('../utils/api-helpers', () => ({
  cdfApiFetch: vi.fn().mockResolvedValue({ ok: true }),
  parseJsonResponse: vi.fn().mockResolvedValue({ organization: 'acme' }),
}));

function makeSdk(overrides: Partial<CogniteClient> = {}): CogniteClient {
  return {
    project: 'test-project',
    getBaseUrl: vi.fn().mockReturnValue('https://api.cognitedata.com'),
    ...overrides,
  } as unknown as CogniteClient;
}

const DEFAULT_INPUT = {
  assetExternalId: 'asset-001',
  assetSpace: 'my-space',
  canvasName: 'Test Canvas',
};

describe('generateWorkPackageDirect', () => {
  it('returns a DirectWorkPackageResult with canvasId and canvasLink', async () => {
    const sdk = makeSdk();
    const result = await generateWorkPackageDirect(sdk, 'test-project', DEFAULT_INPUT);
    expect(result.canvasId).toBe('canvas-001');
    expect(result.canvasLink).toBe('https://fusion.cognite.com/canvas/canvas-001');
  });

  it('uses pre-fetched resources when provided', async () => {
    const { getAllAssetResources } = await import('./resources');
    vi.mocked(getAllAssetResources).mockClear();

    const sdk = makeSdk();
    const result = await generateWorkPackageDirect(sdk, 'test-project', {
      ...DEFAULT_INPUT,
      resources: { file: [], timeSeries: [] },
    });

    expect(getAllAssetResources).not.toHaveBeenCalled();
    expect(result.resources).toEqual({ file: [], timeSeries: [] });
  });

  it('fetches resources when not provided', async () => {
    const { getAllAssetResources } = await import('./resources');
    vi.mocked(getAllAssetResources).mockClear();

    const sdk = makeSdk();
    await generateWorkPackageDirect(sdk, 'test-project', DEFAULT_INPUT);

    expect(getAllAssetResources).toHaveBeenCalledWith(sdk, 'asset-001', 'my-space');
  });

  it('calls onProgress callback with progress steps', async () => {
    const onProgress = vi.fn();
    const sdk = makeSdk();
    await generateWorkPackageDirect(sdk, 'test-project', { ...DEFAULT_INPUT, onProgress });
    expect(onProgress).toHaveBeenCalledWith('asset', expect.any(String));
    expect(onProgress).toHaveBeenCalledWith('canvas', expect.any(String));
    expect(onProgress).toHaveBeenCalledWith('done', expect.any(String));
  });

  it('sets isUpdate to true when existingCanvasId is provided', async () => {
    const sdk = makeSdk();
    const result = await generateWorkPackageDirect(sdk, 'test-project', {
      ...DEFAULT_INPUT,
      existingCanvasId: 'existing-canvas',
    });
    expect(result.isUpdate).toBe(true);
  });

  it('sets isUpdate to false when no existingCanvasId', async () => {
    const sdk = makeSdk();
    const result = await generateWorkPackageDirect(sdk, 'test-project', DEFAULT_INPUT);
    expect(result.isUpdate).toBe(false);
  });

  it('includes asset in the result', async () => {
    const sdk = makeSdk();
    const result = await generateWorkPackageDirect(sdk, 'test-project', DEFAULT_INPUT);
    expect(result.asset.assetExternalId).toBe('asset-001');
    expect(result.asset.space).toBe('my-space');
  });

  it('includes validation in the result', async () => {
    const sdk = makeSdk();
    const result = await generateWorkPackageDirect(sdk, 'test-project', DEFAULT_INPUT);
    expect(result.validation).toEqual({ success: true, errors: [] });
  });

  it('falls back to default cluster when getBaseUrl throws', async () => {
    const { extractClusterFromUrl } = await import('./canvas-builder');
    vi.mocked(extractClusterFromUrl).mockImplementationOnce(() => {
      throw new Error('cannot parse');
    });

    const sdk = makeSdk();
    const result = await generateWorkPackageDirect(sdk, 'test-project', DEFAULT_INPUT);
    expect(result.canvasLink).toBeDefined();
  });

  it('uses default organization when API call fails', async () => {
    const { cdfApiFetch } = await import('../utils/api-helpers');
    vi.mocked(cdfApiFetch).mockRejectedValueOnce(new Error('network'));

    const sdk = makeSdk();
    const result = await generateWorkPackageDirect(sdk, 'test-project', DEFAULT_INPUT);
    expect(result.canvasLink).toBeDefined();
  });
});
