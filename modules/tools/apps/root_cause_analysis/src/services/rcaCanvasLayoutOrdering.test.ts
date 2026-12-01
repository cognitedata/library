import { describe, expect, it } from 'vitest';

import {
  buildEquipmentTagLinks,
  equipmentTagLinkMap,
  orderCanvasEntriesForEquipmentTags,
  orderFdmCanvasItemsForEquipmentTags,
} from './rcaCanvasLayoutOrdering';

import type { EnrichedRelatedAsset } from '@/services/relatedAssets';
import type { CanvasItem } from '@/work_package_backend/types';

function fdmItem(space: string, externalId: string): CanvasItem {
  return {
    type: 'fdmInstance',
    containerId: 'container',
    instanceSpace: space,
    instanceExternalId: externalId,
    viewSpace: 'cdf_cdm',
    viewExternalId: 'CogniteAsset',
    viewVersion: 'v1',
    label: externalId,
  };
}

describe(buildEquipmentTagLinks.name, () => {
  it('links equipment tags referenced by equipment asset property', () => {
    const assets: EnrichedRelatedAsset[] = [
      {
        space: 'sp',
        externalId: 'tag-1',
        entityType: 'equipmentTag',
        name: 'FT-101',
        properties: {},
      },
      {
        space: 'sp',
        externalId: 'eq-1',
        entityType: 'equipment',
        name: 'Pump',
        properties: {
          asset: { space: 'sp', externalId: 'tag-1' },
        },
      },
    ];

    expect(buildEquipmentTagLinks(assets)).toEqual([
      {
        equipmentSpace: 'sp',
        equipmentExternalId: 'eq-1',
        tagSpace: 'sp',
        tagExternalId: 'tag-1',
      },
    ]);
  });
});

describe(orderFdmCanvasItemsForEquipmentTags.name, () => {
  it('places each tag immediately before its equipment', () => {
    const links = equipmentTagLinkMap([
      {
        equipmentSpace: 'sp',
        equipmentExternalId: 'eq-1',
        tagSpace: 'sp',
        tagExternalId: 'tag-1',
      },
    ]);

    const ordered = orderFdmCanvasItemsForEquipmentTags(
      [fdmItem('sp', 'eq-1'), fdmItem('sp', 'tag-1')],
      links,
    );

    expect(ordered.map((item) => item.instanceExternalId)).toEqual(['tag-1', 'eq-1']);
  });
});

describe(orderCanvasEntriesForEquipmentTags.name, () => {
  it('aligns tags to equipment columns and reorders within column', () => {
    const links = equipmentTagLinkMap([
      {
        equipmentSpace: 'sp',
        equipmentExternalId: 'eq-1',
        tagSpace: 'sp',
        tagExternalId: 'tag-1',
      },
    ]);

    const entries = orderCanvasEntriesForEquipmentTags(
      [
        { columnIndex: 0, item: fdmItem('sp', 'eq-1') },
        { columnIndex: 1, item: fdmItem('sp', 'tag-1') },
      ],
      links,
    );

    expect(entries.map((entry) => entry.item.instanceExternalId)).toEqual(['tag-1', 'eq-1']);
    expect(entries.every((entry) => entry.columnIndex === 0)).toBe(true);
  });
});
