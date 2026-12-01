/**
 * Column entry ordering: linked equipment tags directly above equipment.
 */


import { catalogInstanceKey } from '@/services/rcaDataCatalog';
import type { EnrichedRelatedAsset } from '@/services/relatedAssets';
import { parseInstanceDirectRef } from '@/utils/cdfDirectRef';
import type { ColumnLayoutEntry } from '@/work_package_backend';
import type { CanvasItem } from '@/work_package_backend/types';

export interface EquipmentTagLink {
  equipmentSpace: string;
  equipmentExternalId: string;
  tagSpace: string;
  tagExternalId: string;
}

function fdmInstanceKey(item: CanvasItem): string | null {
  if (item.type !== 'fdmInstance') return null;
  if (!item.instanceSpace || !item.instanceExternalId) return null;
  return catalogInstanceKey(item.instanceSpace, item.instanceExternalId);
}

export function buildEquipmentTagLinks(
  assets: EnrichedRelatedAsset[],
): EquipmentTagLink[] {
  const byKey = new Map(
    assets.map((a) => [catalogInstanceKey(a.space, a.externalId), a]),
  );
  const links: EquipmentTagLink[] = [];

  for (const asset of assets) {
    if (asset.entityType !== 'equipment') continue;
    const tagRef = parseInstanceDirectRef(asset.properties.asset);
    if (!tagRef) continue;

    const tag = byKey.get(catalogInstanceKey(tagRef.space, tagRef.externalId));
    if (!tag || tag.entityType !== 'equipmentTag') continue;

    links.push({
      equipmentSpace: asset.space,
      equipmentExternalId: asset.externalId,
      tagSpace: tag.space,
      tagExternalId: tag.externalId,
    });
  }

  return links;
}

export function equipmentTagLinkMap(
  links: readonly EquipmentTagLink[],
): Map<string, string> {
  return new Map(
    links.map((link) => [
      catalogInstanceKey(link.equipmentSpace, link.equipmentExternalId),
      catalogInstanceKey(link.tagSpace, link.tagExternalId),
    ]),
  );
}

function moveLinkedTagsToEquipmentColumns(
  entries: ColumnLayoutEntry[],
  equipmentToTag: ReadonlyMap<string, string>,
): ColumnLayoutEntry[] {
  const items = entries.map((entry) => ({ ...entry }));
  const keyToIndex = new Map<string, number>();

  items.forEach((entry, index) => {
    const key = fdmInstanceKey(entry.item);
    if (key) keyToIndex.set(key, index);
  });

  for (const [equipmentKey, tagKey] of equipmentToTag) {
    const equipmentIndex = keyToIndex.get(equipmentKey);
    const tagIndex = keyToIndex.get(tagKey);
    if (equipmentIndex === undefined || tagIndex === undefined) continue;
    if (items[equipmentIndex].columnIndex === items[tagIndex].columnIndex) {
      continue;
    }
    items[tagIndex] = {
      ...items[tagIndex],
      columnIndex: items[equipmentIndex].columnIndex,
    };
  }

  return items;
}

function reorderColumnEntries(
  columnEntries: ColumnLayoutEntry[],
  equipmentToTag: ReadonlyMap<string, string>,
): ColumnLayoutEntry[] {
  if (equipmentToTag.size === 0) return columnEntries;

  const entries = [...columnEntries];

  for (let i = 0; i < entries.length; i++) {
    const equipmentKey = fdmInstanceKey(entries[i].item);
    if (!equipmentKey) continue;

    const tagKey = equipmentToTag.get(equipmentKey);
    if (!tagKey) continue;

    const tagIndex = entries.findIndex(
      (entry, index) =>
        index !== i && fdmInstanceKey(entry.item) === tagKey,
    );
    if (tagIndex < 0) continue;

    const [tagEntry] = entries.splice(tagIndex, 1);
    const insertIndex = tagIndex < i ? i - 1 : i;
    entries.splice(insertIndex, 0, tagEntry);
  }

  return entries;
}

/**
 * Place each linked equipment tag immediately before its equipment within the column.
 * Tags in other columns are moved to the equipment column first.
 */
export function orderCanvasEntriesForEquipmentTags(
  entries: ColumnLayoutEntry[],
  equipmentToTag: ReadonlyMap<string, string>,
): ColumnLayoutEntry[] {
  if (equipmentToTag.size === 0) return entries;

  const aligned = moveLinkedTagsToEquipmentColumns(entries, equipmentToTag);
  const byColumn = new Map<number, ColumnLayoutEntry[]>();

  for (const entry of aligned) {
    const list = byColumn.get(entry.columnIndex) ?? [];
    list.push(entry);
    byColumn.set(entry.columnIndex, list);
  }

  const reordered: ColumnLayoutEntry[] = [];
  for (const columnIndex of [...byColumn.keys()].sort((a, b) => a - b)) {
    reordered.push(
      ...reorderColumnEntries(byColumn.get(columnIndex)!, equipmentToTag),
    );
  }

  return reordered;
}

function reorderFdmItems(
  items: CanvasItem[],
  equipmentToTag: ReadonlyMap<string, string>,
): CanvasItem[] {
  if (equipmentToTag.size === 0) return items;

  const entries = [...items];

  for (let i = 0; i < entries.length; i++) {
    const equipmentKey = fdmInstanceKey(entries[i]);
    if (!equipmentKey) continue;

    const tagKey = equipmentToTag.get(equipmentKey);
    if (!tagKey) continue;

    const tagIndex = entries.findIndex(
      (item, index) => index !== i && fdmInstanceKey(item) === tagKey,
    );
    if (tagIndex < 0) continue;

    const [tagItem] = entries.splice(tagIndex, 1);
    const insertIndex = tagIndex < i ? i - 1 : i;
    entries.splice(insertIndex, 0, tagItem);
  }

  return entries;
}

/** Place each linked equipment tag immediately before its equipment. */
export function orderFdmCanvasItemsForEquipmentTags(
  items: CanvasItem[],
  equipmentToTag: ReadonlyMap<string, string>,
): CanvasItem[] {
  return reorderFdmItems(items, equipmentToTag);
}
