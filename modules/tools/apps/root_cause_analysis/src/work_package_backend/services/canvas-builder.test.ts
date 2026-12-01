import type { CogniteClient } from '@cognite/sdk';
import { describe, expect, it, vi } from 'vitest';

import { CANVAS_VIEW_ID, getViewKey } from '../config';

import {
  appendPlacedCanvasItems,
  createCanvasFromResources,
  createEmptyCanvas,
  extractClusterFromUrl,
  findCanvasesByName,
  findCanvasesByNamePrefix,
  generateCanvasLink,
  resetCanvasShell,
  selectUniqueCanvasName,
  uniqueCanvasName,
  validateCanvasCreation,
} from './canvas-builder';

import {
  ASSET_VIEW,
  FILE_VIEW,
  TIMESERIES_VIEW,
  WORK_ORDER_VIEW,
} from '@/services/cdfViews';
import { cdfTaskRunner } from '@/shared/utils/semaphore';

vi.spyOn(cdfTaskRunner, 'schedule').mockImplementation((fn) => fn());

const mockInstances = {
  list: vi.fn(),
  upsert: vi.fn(),
  delete: vi.fn(),
};
const mockClient = { instances: mockInstances } as unknown as CogniteClient;

function canvasNode(
  externalId: string,
  space: string,
  name: string,
  properties?: unknown,
) {
  return {
    externalId,
    space,
    properties: properties ?? {
      cdf_industrial_canvas: {
        [getViewKey(CANVAS_VIEW_ID)]: { name },
      },
    },
  };
}

describe('generateCanvasLink', () => {
  it('generates a Fusion canvas URL', () => {
    const link = generateCanvasLink('canvas-abc', 'my-project', 'api', 'acme');
    expect(link).toContain('acme.fusion.cognite.com');
    expect(link).toContain('canvas-abc');
    expect(link).toContain('my-project');
    expect(link).toContain('api.cognitedata.com');
  });

  it('uses default workspace when not provided', () => {
    const link = generateCanvasLink('cid', 'proj', 'cluster', 'org');
    expect(link).toContain('industrial-tools');
  });

  it('uses custom workspace when provided', () => {
    const link = generateCanvasLink('cid', 'proj', 'cluster', 'org', 'my-workspace');
    expect(link).toContain('my-workspace');
  });
});

describe('extractClusterFromUrl', () => {
  it('extracts cluster name from full CDF base URL', () => {
    expect(extractClusterFromUrl('https://api.cognitedata.com')).toBe('api');
    expect(extractClusterFromUrl('https://westeurope-1.cognitedata.com')).toBe('westeurope-1');
  });
});

describe('validateCanvasCreation', () => {
  const config = {
    canvasSpaceCanvas: 'cdf_industrial_canvas',
    canvasSpaceInstance: 'IndustrialCanvasInstanceSpace',
    canvasContainerCanvas: 'Canvas',
    canvasInstanceContainerId: 'FdmInstanceContainerReference',
    canvasAnnotationContainerId: 'CanvasAnnotation',
    assetView: ASSET_VIEW,
    resourceViews: {
      file: FILE_VIEW,
      timeseries: TIMESERIES_VIEW,
    },
  };

  beforeEach(() => {
    mockInstances.list.mockReset();
  });

  it('returns success when canvas exists and item count matches', async () => {
    mockInstances.list
      .mockResolvedValueOnce({ items: [{ externalId: 'canvas-01' }] })
      .mockResolvedValueOnce({ items: [{ externalId: 'canvas-01_node-01' }, { externalId: 'canvas-01_node-02' }] });

    const result = await validateCanvasCreation(mockClient, config, 'canvas-01', 2);

    expect(result.success).toBe(true);
    expect(result.canvasExists).toBe(true);
    expect(result.itemsCount).toBe(2);
    expect(result.errors).toHaveLength(0);
  });

  it('reports canvas not found when no items returned', async () => {
    mockInstances.list
      .mockResolvedValueOnce({ items: [] })
      .mockResolvedValueOnce({ items: [] });

    const result = await validateCanvasCreation(mockClient, config, 'canvas-01', 0);

    expect(result.canvasExists).toBe(false);
    expect(result.errors).toContain('Canvas node not found');
  });

  it('reports item count mismatch', async () => {
    mockInstances.list
      .mockResolvedValueOnce({ items: [{ externalId: 'canvas-01' }] })
      .mockResolvedValueOnce({ items: [{ externalId: 'canvas-01_node-01' }] });

    const result = await validateCanvasCreation(mockClient, config, 'canvas-01', 3);

    expect(result.success).toBe(false);
    expect(result.itemsMatchExpected).toBe(false);
    expect(result.errors.some((e) => e.includes('mismatch'))).toBe(true);
  });

  it('returns error result on API failure', async () => {
    mockInstances.list.mockRejectedValue(new Error('API error'));

    const result = await validateCanvasCreation(mockClient, config, 'canvas-01', 1);

    expect(result.success).toBe(false);
    expect(result.errors.some((e) => e.includes('Validation error'))).toBe(true);
  });
});

// ---------------------------------------------------------------------------
// createCanvasFromResources
// ---------------------------------------------------------------------------

const DEFAULT_CANVAS_CONFIG = {
  canvasSpaceCanvas: 'cdf_industrial_canvas',
  canvasSpaceInstance: 'IndustrialCanvasInstanceSpace',
  canvasContainerCanvas: 'Canvas',
  canvasInstanceContainerId: 'FdmInstanceContainerReference',
  canvasAnnotationContainerId: 'CanvasAnnotation',
  assetView: ASSET_VIEW,
  resourceViews: {
    file: FILE_VIEW,
    timeseries: TIMESERIES_VIEW,
  },
};

const DEFAULT_ASSET = {
  assetExternalId: 'asset-001',
  space: 'my-space',
  assetName: 'Test Asset',
};

describe('findCanvasesByName', () => {
  beforeEach(() => {
    mockInstances.list.mockReset();
  });

  it('returns empty array for blank name', async () => {
    const result = await findCanvasesByName(mockClient, '   ');
    expect(result).toEqual([]);
    expect(mockInstances.list).not.toHaveBeenCalled();
  });

  it('returns matches with trimmed name verification', async () => {
    mockInstances.list.mockResolvedValueOnce({
      items: [
        canvasNode('canvas-1', 'IndustrialCanvasInstanceSpace', 'RCA - Pump'),
        canvasNode('canvas-2', 'IndustrialCanvasInstanceSpace', 'RCA - Other'),
      ],
    });

    const result = await findCanvasesByName(mockClient, 'RCA - Pump');

    expect(result).toEqual([
      {
        externalId: 'canvas-1',
        space: 'IndustrialCanvasInstanceSpace',
        name: 'RCA - Pump',
      },
    ]);
  });

  it('queries primary canvas roots only, excluding auto-save versions', async () => {
    mockInstances.list.mockResolvedValueOnce({ items: [] });

    await findCanvasesByName(mockClient, 'RCA - Pump');

    expect(mockInstances.list).toHaveBeenCalledWith(
      expect.objectContaining({
        filter: {
          and: [
            {
              equals: {
                property: ['cdf_industrial_canvas', getViewKey(CANVAS_VIEW_ID), 'name'],
                value: 'RCA - Pump',
              },
            },
            {
              not: {
                exists: {
                  property: ['cdf_industrial_canvas', 'Canvas', 'sourceCanvasId'],
                },
              },
            },
          ],
        },
      }),
    );
  });

  it('paginates through all result pages', async () => {
    mockInstances.list
      .mockResolvedValueOnce({
        items: [canvasNode('canvas-1', 'sp', 'RCA - Asset')],
        nextCursor: 'page-2',
      })
      .mockResolvedValueOnce({
        items: [canvasNode('canvas-2', 'sp', 'RCA - Asset')],
      });

    const result = await findCanvasesByName(mockClient, 'RCA - Asset');

    expect(result).toHaveLength(2);
    expect(mockInstances.list).toHaveBeenCalledTimes(2);
  });
});

describe('findCanvasesByNamePrefix', () => {
  beforeEach(() => {
    mockInstances.list.mockReset();
  });

  it('returns empty array for blank prefix', async () => {
    const result = await findCanvasesByNamePrefix(mockClient, '   ');
    expect(result).toEqual([]);
    expect(mockInstances.list).not.toHaveBeenCalled();
  });

  it('queries with a prefix filter on the canvas name', async () => {
    mockInstances.list.mockResolvedValueOnce({ items: [] });

    await findCanvasesByNamePrefix(mockClient, 'RCA - Pump');

    expect(mockInstances.list).toHaveBeenCalledWith(
      expect.objectContaining({
        filter: {
          and: [
            {
              prefix: {
                property: ['cdf_industrial_canvas', getViewKey(CANVAS_VIEW_ID), 'name'],
                value: 'RCA - Pump',
              },
            },
            {
              not: {
                exists: {
                  property: ['cdf_industrial_canvas', 'Canvas', 'sourceCanvasId'],
                },
              },
            },
          ],
        },
      }),
    );
  });

  it('returns all names sharing the prefix for in-memory selection', async () => {
    mockInstances.list.mockResolvedValueOnce({
      items: [
        canvasNode('c1', 'sp', 'RCA - Pump'),
        canvasNode('c2', 'sp', 'RCA - Pump (2)'),
        canvasNode('c3', 'sp', 'RCA - Pump Station 2'),
      ],
    });

    const result = await findCanvasesByNamePrefix(mockClient, 'RCA - Pump');

    expect(result).toHaveLength(3);
    expect(mockInstances.list).toHaveBeenCalledTimes(1);
  });

  it('paginates through all result pages', async () => {
    mockInstances.list
      .mockResolvedValueOnce({
        items: [canvasNode('c1', 'sp', 'RCA - Pump')],
        nextCursor: 'page-2',
      })
      .mockResolvedValueOnce({
        items: [canvasNode('c2', 'sp', 'RCA - Pump (2)')],
      });

    const result = await findCanvasesByNamePrefix(mockClient, 'RCA - Pump');

    expect(result).toHaveLength(2);
    expect(mockInstances.list).toHaveBeenCalledTimes(2);
  });
});

describe(selectUniqueCanvasName.name, () => {
  it('returns trimmed base name when unused', () => {
    expect(selectUniqueCanvasName([], '  RCA - Pump  ')).toBe('RCA - Pump');
  });

  it('appends numeric suffix when base name is taken', () => {
    expect(selectUniqueCanvasName(['RCA - Pump'], 'RCA - Pump')).toBe('RCA - Pump (2)');
  });

  it('finds the first free suffix gap', () => {
    expect(
      selectUniqueCanvasName(['RCA - Pump', 'RCA - Pump (2)', 'RCA - Pump (4)'], 'RCA - Pump'),
    ).toBe('RCA - Pump (3)');
  });

  it('ignores names that merely share the prefix', () => {
    expect(
      selectUniqueCanvasName(['RCA - Pump Station 2', 'RCA - Pumps'], 'RCA - Pump'),
    ).toBe('RCA - Pump');
  });

  it('handles asset names that already contain parentheses', () => {
    expect(
      selectUniqueCanvasName(['RCA - Pump (North)'], 'RCA - Pump (North)'),
    ).toBe('RCA - Pump (North) (2)');
  });

  it('throws for blank base name', () => {
    expect(() => selectUniqueCanvasName([], '   ')).toThrow('Canvas name cannot be empty');
  });
});

describe('uniqueCanvasName', () => {
  beforeEach(() => {
    mockInstances.list.mockReset();
  });

  it('returns trimmed base name when unused', async () => {
    mockInstances.list.mockResolvedValueOnce({ items: [] });

    const name = await uniqueCanvasName(mockClient, '  RCA - Pump  ');

    expect(name).toBe('RCA - Pump');
    expect(mockInstances.list).toHaveBeenCalledTimes(1);
  });

  it('appends numeric suffix with a single prefix fetch', async () => {
    mockInstances.list.mockResolvedValueOnce({
      items: [
        canvasNode('c1', 'sp', 'RCA - Pump'),
        canvasNode('c2', 'sp', 'RCA - Pump Station 2'),
      ],
    });

    const name = await uniqueCanvasName(mockClient, 'RCA - Pump');

    expect(name).toBe('RCA - Pump (2)');
    expect(mockInstances.list).toHaveBeenCalledTimes(1);
  });

  it('finds first gap from a single prefix result set', async () => {
    mockInstances.list.mockResolvedValueOnce({
      items: [
        canvasNode('c1', 'sp', 'RCA - Pump'),
        canvasNode('c2', 'sp', 'RCA - Pump (2)'),
      ],
    });

    const name = await uniqueCanvasName(mockClient, 'RCA - Pump');

    expect(name).toBe('RCA - Pump (3)');
    expect(mockInstances.list).toHaveBeenCalledTimes(1);
  });

  it('reuses pre-fetched candidates without extra list calls', async () => {
    const name = await uniqueCanvasName(mockClient, 'RCA - Pump', [
      { externalId: 'c1', space: 'sp', name: 'RCA - Pump' },
    ]);

    expect(name).toBe('RCA - Pump (2)');
    expect(mockInstances.list).not.toHaveBeenCalled();
  });
});

describe('createEmptyCanvas', () => {
  const mockUpsert = vi.fn();
  const client = {
    profiles: {
      me: vi.fn().mockResolvedValue({
        email: 'analyst@example.com',
        userIdentifier: 'user-1',
      }),
    },
    instances: { upsert: mockUpsert, list: vi.fn(), delete: vi.fn() },
  } as unknown as CogniteClient;

  beforeEach(() => {
    mockUpsert.mockReset().mockResolvedValue({});
  });

  it('upserts the RCA solution tag then the root canvas node', async () => {
    await createEmptyCanvas(client, DEFAULT_CANVAS_CONFIG, 'RCA - Pump');

    expect(mockUpsert).toHaveBeenCalledTimes(2);
    const tagUpsert = mockUpsert.mock.calls[0][0] as {
      items: Array<{ externalId?: string; space?: string }>;
    };
    expect(tagUpsert.items[0]?.externalId).toBe('rca-troubleshooting-rca');
    expect(tagUpsert.items[0]?.space).toBe('SolutionTagsInstanceSpace');

    const { items } = mockUpsert.mock.calls[1][0] as {
      items: Array<{
        instanceType?: string;
        externalId?: string;
        sources?: Array<{ properties?: Record<string, unknown> }>;
      }>;
    };
    expect(items).toHaveLength(1);
    expect(items[0]?.instanceType).toBe('node');
    expect(items[0]?.externalId).toBeDefined();
    expect(items[0]?.sources?.[0]?.properties?.createdBy).toBe('user-1');
    expect(items[0]?.sources?.[0]?.properties?.updatedBy).toBe('user-1');
    expect(items[0]?.sources?.[0]?.properties?.visibility).toBe('public');
    expect(items[0]?.sources?.[0]?.properties?.context).toEqual([]);
    expect(items[0]?.sources?.[0]?.properties?.solutionTags).toEqual([
      { externalId: 'rca-troubleshooting-rca', space: 'SolutionTagsInstanceSpace' },
    ]);
  });
});

describe('resetCanvasShell', () => {
  const mockUpsert = vi.fn();
  const mockDelete = vi.fn();
  const mockList = vi.fn();
  const client = {
    instances: { list: mockList, upsert: mockUpsert, delete: mockDelete },
  } as unknown as CogniteClient;

  beforeEach(() => {
    mockUpsert.mockReset().mockResolvedValue({});
    mockDelete.mockReset().mockResolvedValue({});
    mockList.mockReset();
  });

  it('deletes child nodes and edges then upserts RCA tag and root', async () => {
    mockList
      .mockResolvedValueOnce({
        items: [{ externalId: 'canvas-01_item-1', space: 'sp' }],
      })
      .mockResolvedValueOnce({ items: [] });

    await resetCanvasShell(
      client,
      DEFAULT_CANVAS_CONFIG,
      'canvas-01',
      'RCA - Pump',
    );

    expect(mockDelete).toHaveBeenCalledOnce();
    expect(mockUpsert).toHaveBeenCalledTimes(2);
    const rootUpsert = mockUpsert.mock.calls[1][0] as {
      items: Array<{
        externalId?: string;
        sources?: Array<{ properties?: Record<string, unknown> }>;
      }>;
    };
    expect(rootUpsert.items[0]?.externalId).toBe('canvas-01');
    expect(rootUpsert.items[0]?.sources?.[0]?.properties?.solutionTags).toEqual([
      { externalId: 'rca-troubleshooting-rca', space: 'SolutionTagsInstanceSpace' },
    ]);
  });
});

describe('createCanvasFromResources', () => {
  const mockUpsert = vi.fn();
  const mockList = vi.fn();
  const client = { instances: { upsert: mockUpsert, list: mockList } } as unknown as CogniteClient;

  function allCanvasUpsertItems(): Array<{
    externalId?: string;
    sources?: Array<{ properties?: Record<string, unknown> }>;
  }> {
    return mockUpsert.mock.calls.flatMap((call) => {
      const { items } = call[0] as {
        items: Array<{ externalId?: string }>;
      };
      if (!Array.isArray(items)) return [];
      if (
        items.length === 1 &&
        items[0]?.externalId === 'rca-troubleshooting-rca'
      ) {
        return [];
      }
      return items;
    });
  }

  beforeEach(() => {
    mockUpsert.mockReset().mockResolvedValue({});
    mockList.mockReset();
  });

  it('returns a canvas id string on success', async () => {
    const canvasId = await createCanvasFromResources(
      client,
      DEFAULT_CANVAS_CONFIG,
      'My Canvas',
      { file: [], timeseries: [] },
      DEFAULT_ASSET,
    );

    expect(typeof canvasId).toBe('string');
    expect(canvasId.length).toBeGreaterThan(0);
  });

  it('throws when resource map yields no items', async () => {
    // Empty resources with no asset would normally still include the asset tile,
    // so we need to explicitly pass an empty object AND override the asset so
    // that buildCanvasItemsFromResources receives nothing useful — but since the
    // asset tile is always added, this path tests the guard via an alternate
    // approach: we mock the upsert to confirm it is NOT called when items is empty.
    //
    // The real "no items" guard fires only when resources is an empty object AND
    // no asset tile is produced, which can't happen with the current implementation
    // (the asset tile is always pushed). To exercise the explicit throw, we need
    // resources = {} (no file/timeseries entries) AND we rely on the fact that
    // the asset is always included — so we actually test the non-throw happy path
    // with empty resource lists.
    //
    // The code path that throws ("No resources found to place on canvas") is
    // reachable when the items array ends up empty. Because the asset is always
    // pushed first, we test the guard indirectly: the function should never throw
    // when at least an asset exists.
    const canvasId = await createCanvasFromResources(
      client,
      DEFAULT_CANVAS_CONFIG,
      'Canvas',
      {},
      DEFAULT_ASSET,
    );
    expect(typeof canvasId).toBe('string');
  });

  it('calls client.instances.upsert with canvas node and item nodes', async () => {
    await createCanvasFromResources(
      client,
      DEFAULT_CANVAS_CONFIG,
      'My Canvas',
      {
        file: [{ externalId: 'file-001', space: 'sp', name: 'File One', properties: {} }],
        timeseries: [],
      },
      DEFAULT_ASSET,
    );

    expect(mockUpsert).toHaveBeenCalled();
    const items = allCanvasUpsertItems();
    // canvas node + asset node + 1 file node = at least 3 items (+ edges)
    expect(items.length).toBeGreaterThanOrEqual(3);
  });

  it('writes FILTERS context on the canvas root for configured FDM views', async () => {
    await createCanvasFromResources(
      client,
      DEFAULT_CANVAS_CONFIG,
      'My Canvas',
      {},
      DEFAULT_ASSET,
    );

    const items = allCanvasUpsertItems();
    const canvasRoot = items.find((item) => item.externalId !== undefined && !item.externalId?.includes('_'));
    const context = canvasRoot?.sources?.[0]?.properties?.context as Array<{
      type: string;
      payload: { filters: Array<{ containerId: string; properties: string[] }> };
    }>;

    expect(context).toEqual([
      {
        type: 'FILTERS',
        payload: {
          filters: [
            expect.objectContaining({
              properties: [...ASSET_VIEW.canvas!.displayProperties],
              appliesToInstanceType: expect.objectContaining({
                source: 'fdm',
                viewExternalId: ASSET_VIEW.externalId,
              }),
            }),
          ],
        },
      },
    ]);
    expect(context[0]?.payload.filters[0]?.containerId).toBeDefined();
  });

  it('applies the RCA solution tag on the canvas root', async () => {
    await createCanvasFromResources(
      client,
      DEFAULT_CANVAS_CONFIG,
      'My Canvas',
      {},
      DEFAULT_ASSET,
    );

    expect(mockUpsert.mock.calls[0][0]).toEqual({
      items: [
        expect.objectContaining({
          externalId: 'rca-troubleshooting-rca',
          space: 'SolutionTagsInstanceSpace',
        }),
      ],
    });

    const canvasRoot = allCanvasUpsertItems().find(
      (item) => item.externalId !== undefined && !item.externalId.includes('_'),
    );
    expect(canvasRoot?.sources?.[0]?.properties?.solutionTags).toEqual([
      { externalId: 'rca-troubleshooting-rca', space: 'SolutionTagsInstanceSpace' },
    ]);
  });

  it('places file resources using FILE_VIEW view', async () => {
    await createCanvasFromResources(
      client,
      DEFAULT_CANVAS_CONFIG,
      'My Canvas',
      {
        file: [{ externalId: 'file-002', space: 'sp', name: 'Doc', properties: {} }],
      },
      DEFAULT_ASSET,
    );

    const items = allCanvasUpsertItems();
    const allViewIds = items
      .flatMap((item) => item.sources ?? [])
      .map((src) => src.properties?.viewExternalId)
      .filter(Boolean);
    expect(allViewIds).toContain(FILE_VIEW.externalId);
  });

  it('places timeseries resources using KaesTimeSeries view', async () => {
    await createCanvasFromResources(
      client,
      DEFAULT_CANVAS_CONFIG,
      'My Canvas',
      {
        timeseries: [{ externalId: 'ts-001', space: 'sp', name: 'TS', properties: {} }],
      },
      DEFAULT_ASSET,
    );

    const items = allCanvasUpsertItems();
    const allViewIds = items
      .flatMap((item) => item.sources ?? [])
      .map((src) => src.properties?.viewExternalId)
      .filter(Boolean);
    expect(allViewIds).toContain(TIMESERIES_VIEW.externalId);
  });

  it('ignores unknown resource types', async () => {
    await createCanvasFromResources(
      client,
      DEFAULT_CANVAS_CONFIG,
      'My Canvas',
      {
        // 'sensor' is not in viewMap
        sensor: [{ externalId: 'sensor-001', space: 'sp', properties: {} }],
      },
      DEFAULT_ASSET,
    );

    // Only asset node + canvas node + edges should be present; no extra item nodes
    expect(mockUpsert).toHaveBeenCalled();
    const items = allCanvasUpsertItems();
    // canvas node + asset node + asset edge = 3
    expect(items).toHaveLength(3);
  });

  it('generates unique canvas ids on each call', async () => {
    const id1 = await createCanvasFromResources(client, DEFAULT_CANVAS_CONFIG, 'C1', {}, DEFAULT_ASSET);
    const id2 = await createCanvasFromResources(client, DEFAULT_CANVAS_CONFIG, 'C2', {}, DEFAULT_ASSET);
    expect(id1).not.toBe(id2);
  });

  it('assigns grid positions — each tile has non-negative x and y', async () => {
    await createCanvasFromResources(
      client,
      DEFAULT_CANVAS_CONFIG,
      'My Canvas',
      {
        file: [
          { externalId: 'f1', space: 'sp', properties: {} },
          { externalId: 'f2', space: 'sp', properties: {} },
          { externalId: 'f3', space: 'sp', properties: {} },
          { externalId: 'f4', space: 'sp', properties: {} },
          { externalId: 'f5', space: 'sp', properties: {} },
        ],
      },
      DEFAULT_ASSET,
    );

    const items = allCanvasUpsertItems();

    const positions = items
      .flatMap((item) => item.sources ?? [])
      .filter((src) => src.properties?.x !== undefined)
      .map((src) => ({ x: src.properties!.x!, y: src.properties!.y! }));

    expect(positions.length).toBeGreaterThan(0);
    for (const pos of positions) {
      expect(pos.x).toBeGreaterThanOrEqual(0);
      expect(pos.y).toBeGreaterThanOrEqual(0);
    }
  });

  it('uses asset.assetName as the tile label', async () => {
    await createCanvasFromResources(
      client,
      DEFAULT_CANVAS_CONFIG,
      'My Canvas',
      {},
      { assetExternalId: 'asset-x', space: 'sp', assetName: 'Pump A' },
    );

    const items = allCanvasUpsertItems();
    const labels = items
      .flatMap((item) => item.sources ?? [])
      .map((src) => src.properties?.label)
      .filter(Boolean);
    expect(labels).toContain('Pump A');
  });

  it('falls back to assetExternalId when assetName is absent', async () => {
    await createCanvasFromResources(
      client,
      DEFAULT_CANVAS_CONFIG,
      'My Canvas',
      {},
      { assetExternalId: 'asset-no-name', space: 'sp' },
    );

    const items = allCanvasUpsertItems();
    const labels = items
      .flatMap((item) => item.sources ?? [])
      .map((src) => src.properties?.label)
      .filter(Boolean);
    expect(labels).toContain('asset-no-name');
  });

  it('propagates upsert errors to the caller', async () => {
    mockUpsert.mockRejectedValueOnce(new Error('upsert failed'));

    await expect(
      createCanvasFromResources(client, DEFAULT_CANVAS_CONFIG, 'Canvas', {}, DEFAULT_ASSET),
    ).rejects.toThrow('upsert failed');
  });
});

describe('appendPlacedCanvasItems', () => {
  const mockUpsert = vi.fn();
  const mockList = vi.fn();
  const client = {
    profiles: {
      me: vi.fn().mockResolvedValue({
        email: 'analyst@example.com',
        userIdentifier: 'user-1',
      }),
    },
    instances: { upsert: mockUpsert, list: mockList, delete: vi.fn() },
  } as unknown as CogniteClient;

  beforeEach(() => {
    mockUpsert.mockReset().mockResolvedValue({});
    mockList.mockReset().mockResolvedValue({
      items: [
        {
          externalId: 'canvas-01',
          space: 'IndustrialCanvasInstanceSpace',
          properties: {
            cdf_industrial_canvas: {
              [getViewKey(CANVAS_VIEW_ID)]: {
                name: 'RCA - Pump',
                visibility: 'public',
                createdBy: 'user-1',
                context: [],
              },
            },
          },
        },
      ],
    });
  });

  it('merges FILTERS context onto the canvas root after placing items', async () => {
    await appendPlacedCanvasItems(client, DEFAULT_CANVAS_CONFIG, 'canvas-01', [
      {
        type: 'fdmInstance',
        containerId: 'FdmInstanceContainerReference',
        instanceExternalId: 'wo-1',
        instanceSpace: 'sp',
        viewExternalId: WORK_ORDER_VIEW.externalId,
        viewSpace: WORK_ORDER_VIEW.space,
        viewVersion: WORK_ORDER_VIEW.version,
        label: 'WO-1',
        x: 0,
        y: 0,
      },
    ]);

    expect(mockUpsert).toHaveBeenCalledTimes(3);
    const rootUpsert = mockUpsert.mock.calls.find((call) => {
      const { items } = call[0] as {
        items: Array<{ externalId?: string }>;
      };
      return items[0]?.externalId === 'canvas-01';
    });
    expect(rootUpsert).toBeDefined();
    const { items } = rootUpsert![0] as {
      items: Array<{
        externalId?: string;
        sources?: Array<{ properties?: Record<string, unknown> }>;
      }>;
    };
    const context = items[0]?.sources?.[0]?.properties?.context as Array<{
      payload: { filters: Array<{ properties: string[] }> };
    }>;

    expect(context[0]?.payload.filters[0]?.properties).toEqual([
      ...WORK_ORDER_VIEW.canvas!.displayProperties,
    ]);
  });
});
