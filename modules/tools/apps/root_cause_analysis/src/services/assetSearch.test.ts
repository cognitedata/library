import type { CogniteClient, NodeOrEdge } from '@cognite/sdk';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import {
  mapNodeToAsset,
  searchAssetsByPrefix,
  searchAssetsWithAnd,
  searchAssetsWithOr,
} from './assetSearch';

import * as cdfInstanceQuery from '@/services/cdfInstanceQuery';
import type { CdfListNode } from '@/services/cdfInstanceQuery';
import { ASSET_SEARCH_VIEWS } from '@/services/cdfViews';
import { searchInstances } from '@/services/instancesSearch';
import { defined } from '@/test/defined';

vi.mock('@/services/instancesSearch', () => ({
  searchInstances: vi.fn(),
}));

const ASSET_VIEW = defined(ASSET_SEARCH_VIEWS[0]).view;
const ASSET_VIEW_KEY = `${ASSET_VIEW.externalId}/${ASSET_VIEW.version}`;
const sdk = {} as CogniteClient;

const SEARCH_NODE_DEFAULTS = {
  instanceType: 'node' as const,
  createdTime: 0,
  lastUpdatedTime: 0,
  version: 1,
};

function makeAssetItem(
  externalId: string,
  props: Record<string, unknown> = {},
): NodeOrEdge {
  return {
    ...SEARCH_NODE_DEFAULTS,
    externalId,
    space: ASSET_VIEW.space,
    properties: {
      [ASSET_VIEW.space]: {
        [ASSET_VIEW_KEY]: props,
      },
    } as NodeOrEdge['properties'],
  };
}

function makeListNode(
  externalId: string,
  props: Record<string, unknown> = {},
): CdfListNode {
  return {
    externalId,
    space: ASSET_VIEW.space,
    instanceType: 'node',
    properties: {
      [ASSET_VIEW.space]: {
        [ASSET_VIEW_KEY]: props,
      },
    },
  };
}

describe(searchAssetsWithAnd.name, () => {
  beforeEach(() => {
    vi.mocked(searchInstances).mockReset();
  });

  it('searches CogniteAsset with AND operator and configured properties', async () => {
    vi.mocked(searchInstances).mockResolvedValue({
      items: [makeAssetItem('pump-a', { name: 'Pump A', description: 'Main pump' })],
    });

    const results = await searchAssetsWithAnd(sdk, 'pump');

    expect(results).toEqual([
      {
        space: ASSET_VIEW.space,
        externalId: 'pump-a',
        name: 'Pump A',
        description: 'Main pump',
      },
    ]);
    expect(vi.mocked(searchInstances)).toHaveBeenCalledWith(
      sdk,
      expect.objectContaining({
        view: ASSET_VIEW,
        operator: 'AND',
        properties: ['name', 'description'],
      }),
    );
  });

  it('falls back to externalId as display name when name is absent', async () => {
    vi.mocked(searchInstances).mockResolvedValue({
      items: [
        makeAssetItem('pump-tag', {
          aliases: ['P-2201A', 'Feed Pump'],
          description: 'Main feed pump',
        }),
      ],
    });

    const results = await searchAssetsWithAnd(sdk, 'p-2201');

    expect(results[0]?.name).toBe('pump-tag');
  });

  it('maps sourceId when present on the asset', async () => {
    vi.mocked(searchInstances).mockResolvedValue({
      items: [
        makeAssetItem('asset-1', {
          name: 'Pump A',
          sourceId: 'P-2201A',
        }),
      ],
    });

    const results = await searchAssetsWithAnd(sdk, 'p-2201');

    expect(results[0]?.sourceId).toBe('P-2201A');
  });
});

describe(searchAssetsWithOr.name, () => {
  beforeEach(() => {
    vi.mocked(searchInstances).mockReset();
  });

  it('searches CogniteAsset with OR operator', async () => {
    vi.mocked(searchInstances).mockResolvedValue({
      items: [makeAssetItem('pump-a', { name: 'Pump A', description: 'Main pump' })],
    });

    await searchAssetsWithOr(sdk, 'pump seal');

    expect(vi.mocked(searchInstances)).toHaveBeenCalledWith(
      sdk,
      expect.objectContaining({
        view: ASSET_VIEW,
        operator: 'OR',
        properties: ['name', 'description'],
      }),
    );
  });
});

describe(mapNodeToAsset.name, () => {
  it('maps listed node properties to an asset search result', () => {
    const config = defined(ASSET_SEARCH_VIEWS[0]);

    expect(
      mapNodeToAsset(
        makeListNode('pump-a', { name: 'Pump A', description: 'Main pump' }),
        config,
      ),
    ).toEqual({
      space: ASSET_VIEW.space,
      externalId: 'pump-a',
      name: 'Pump A',
      description: 'Main pump',
    });
  });
});

describe(searchAssetsByPrefix.name, () => {
  beforeEach(() => {
    vi.spyOn(cdfInstanceQuery, 'searchNodesByExternalIdPrefix').mockReset();
    vi.spyOn(cdfInstanceQuery, 'searchNodesByViewPropertyPrefix').mockReset();
  });

  it('dedupes prefix matches across externalId and name legs', async () => {
    const node = makeListNode('pump-a', { name: 'Pump A', description: 'Main pump' });
    vi.spyOn(cdfInstanceQuery, 'searchNodesByExternalIdPrefix').mockResolvedValue([node]);
    vi.spyOn(cdfInstanceQuery, 'searchNodesByViewPropertyPrefix').mockResolvedValue([node]);

    const results = await searchAssetsByPrefix(sdk, 'pump', 10);

    expect(results).toEqual([
      {
        space: ASSET_VIEW.space,
        externalId: 'pump-a',
        name: 'Pump A',
        description: 'Main pump',
      },
    ]);
  });
});
