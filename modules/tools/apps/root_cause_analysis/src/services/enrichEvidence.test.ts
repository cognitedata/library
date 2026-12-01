import type { CogniteClient } from '@cognite/sdk';
import { describe, expect, it, vi } from 'vitest';

import { enrichEvidence } from './enrichEvidence';

import { DATA_RETRIEVAL_REF_RESOURCE_DEFS } from '@/services/dataRetrievalTypes';
import type { ParsedEvidence } from '@/services/dataRetrievalTypes'; 
import { getViewPropertyKey, VIEWS } from '@/services/views';
import { cdfTaskRunner } from '@/shared/utils/semaphore';


vi.spyOn(cdfTaskRunner, 'schedule').mockImplementation((fn) => fn());

const FILE_VIEW_KEY = getViewPropertyKey(VIEWS.file);
const TIMESERIES_VIEW_KEY = getViewPropertyKey(VIEWS.timeSeries);
const ASSET_VIEW_KEY = getViewPropertyKey(VIEWS.asset);
const EQUIPMENT_VIEW_KEY = getViewPropertyKey(VIEWS.equipment);

function makeNode(
  externalId: string,
  space: string,
  viewSpace: string,
  viewKey: string,
  props: Record<string, unknown>,
) {
  return {
    externalId,
    space,
    instanceType: 'node' as const,
    properties: {
      [viewSpace]: {
        [viewKey]: props,
      },
    },
  };
}

describe(enrichEvidence.name, () => {
  it('returns empty evidence unchanged without calling CDF', async () => {
    const retrieve = vi.fn();
    const client = { instances: { retrieve } } as unknown as CogniteClient;
    const evidence: ParsedEvidence = {
      files: [],
      timeSeries: [],
      workOrders: [],
      notifications: [],
      assets: [],
    };

    await expect(enrichEvidence(client, evidence)).resolves.toEqual(evidence);
    expect(retrieve).not.toHaveBeenCalled();
  });

  it('enriches files, time series, and related assets with name and description', async () => {
    const retrieve = vi.fn(
      (request: {
        items?: Array<{ externalId: string }>;
        sources: Array<{ source: { externalId: string } }>;
      }) => {
      const requestedIds = new Set(
        (request.items ?? []).map((item) => item.externalId),
      );
      const viewExternalId = request.sources[0]?.source.externalId;
      const items = [];
      if (viewExternalId === VIEWS.file.externalId && requestedIds.has('f1')) {
        items.push(
          makeNode('f1', 'sp', VIEWS.file.space, FILE_VIEW_KEY, {
            name: 'Manual',
            description: 'Ops manual',
          }),
        );
      }
      if (viewExternalId === VIEWS.timeSeries.externalId && requestedIds.has('ts1')) {
        items.push(
          makeNode('ts1', 'sp', VIEWS.timeSeries.space, TIMESERIES_VIEW_KEY, {
            name: 'Vibration',
            description: 'Pump vibration',
          }),
        );
      }
      if (viewExternalId === VIEWS.asset.externalId && requestedIds.has('a1')) {
        items.push(
          makeNode('a1', 'sp', VIEWS.asset.space, ASSET_VIEW_KEY, {
            name: 'Upstream asset',
            description: 'Feed line',
          }),
        );
      }
      if (viewExternalId === VIEWS.equipment.externalId && requestedIds.has('eq1')) {
        items.push(
          makeNode('eq1', 'sp', VIEWS.equipment.space, EQUIPMENT_VIEW_KEY, {
            name: 'Pump',
            description: 'Primary pump',
          }),
        );
      }
      return Promise.resolve({ items });
    });
    const client = { instances: { retrieve } } as unknown as CogniteClient;

    const enriched = await enrichEvidence(client, {
      files: [{ space: 'sp', externalId: 'f1' }],
      timeSeries: [{ space: 'sp', externalId: 'ts1' }],
      workOrders: [],
      notifications: [],
      assets: [
        { space: 'sp', externalId: 'a1', type: 'asset' },
        { space: 'sp', externalId: 'eq1', type: 'equipment' },
      ],
    });

    expect(enriched.files[0]).toMatchObject({
      externalId: 'f1',
      name: 'Manual',
      description: 'Ops manual',
    });
    expect(enriched.timeSeries[0]).toMatchObject({
      externalId: 'ts1',
      name: 'Vibration',
      description: 'Pump vibration',
    });
    expect(enriched.assets[0]).toMatchObject({
      externalId: 'a1',
      name: 'Upstream asset',
      description: 'Feed line',
    });
    expect(enriched.assets[1]).toMatchObject({
      externalId: 'eq1',
      name: 'Pump',
      description: 'Primary pump',
    });
    expect(retrieve).toHaveBeenCalled();
  });

  it('uses title when name is missing', async () => {
    const retrieve = vi.fn(() =>
      Promise.resolve({
        items: [
          makeNode('f1', 'sp', VIEWS.file.space, FILE_VIEW_KEY, {
            title: 'Titled manual',
          }),
        ],
      }),
    );
    const client = { instances: { retrieve } } as unknown as CogniteClient;

    const enriched = await enrichEvidence(client, {
      files: [{ space: 'sp', externalId: 'f1' }],
      timeSeries: [],
      workOrders: [],
      notifications: [],
      assets: [],
    });

    expect(enriched.files[0]?.name).toBe('Titled manual');
  });

  it('falls back to externalId when CDF has no name', async () => {
    const retrieve = vi.fn(() =>
      Promise.resolve({
        items: [
          makeNode('ts1', 'sp', VIEWS.timeSeries.space, TIMESERIES_VIEW_KEY, {}),
        ],
      }),
    );
    const client = { instances: { retrieve } } as unknown as CogniteClient;

    const enriched = await enrichEvidence(client, {
      files: [],
      timeSeries: [{ space: 'sp', externalId: 'ts1' }],
      workOrders: [],
      notifications: [],
      assets: [],
    });

    expect(enriched.timeSeries[0]?.name).toBe('ts1');
  });

  it('returns every registry ref list even when empty', async () => {
    const retrieve = vi.fn();
    const client = { instances: { retrieve } } as unknown as CogniteClient;

    const enriched = await enrichEvidence(client, {
      files: [],
      timeSeries: [],
      workOrders: [],
      notifications: [],
      assets: [],
    });

    for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
      expect(enriched[def.id]).toEqual([]);
    }
  });
});
