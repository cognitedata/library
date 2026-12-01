/**
 * Build industrial canvas root `context` entries (property display filters).
 */

import type { CanvasItem } from '../types';

import { getCanvasDisplayProperties } from '@/services/cdfViews';


export interface CanvasInstanceFilter {
  properties: string[];
  containerId: string;
  appliesToInstanceType: {
    source: 'fdm';
    viewSpace: string;
    viewVersion: string;
    viewExternalId: string;
  };
}

export interface CanvasFiltersContextEntry {
  type: 'FILTERS';
  payload: {
    filters: CanvasInstanceFilter[];
  };
}

export interface CanvasItemPlacement {
  nodeInstanceId: string;
  item: CanvasItem;
}

export function buildFilterForFdmPlacement(
  nodeInstanceId: string,
  item: CanvasItem,
): CanvasInstanceFilter | null {
  if (item.type !== 'fdmInstance') return null;
  if (!item.viewSpace || !item.viewExternalId || !item.viewVersion) {
    return null;
  }

  const displayProperties = getCanvasDisplayProperties(
    item.viewSpace,
    item.viewExternalId,
    item.viewVersion,
  );
  if (!displayProperties?.length) return null;

  return {
    properties: [...displayProperties],
    containerId: nodeInstanceId,
    appliesToInstanceType: {
      source: 'fdm',
      viewSpace: item.viewSpace,
      viewVersion: item.viewVersion,
      viewExternalId: item.viewExternalId,
    },
  };
}

export function buildFiltersContextFromPlacements(
  placements: readonly CanvasItemPlacement[],
): CanvasFiltersContextEntry[] {
  const filters = placements
    .map(({ nodeInstanceId, item }) =>
      buildFilterForFdmPlacement(nodeInstanceId, item),
    )
    .filter((filter): filter is CanvasInstanceFilter => filter !== null);

  if (filters.length === 0) return [];

  return [{ type: 'FILTERS', payload: { filters } }];
}

export function mergeCanvasContext(
  existing: unknown[] | undefined,
  additions: CanvasFiltersContextEntry[],
): unknown[] {
  if (additions.length === 0) {
    return Array.isArray(existing) ? [...existing] : [];
  }

  const merged = Array.isArray(existing) ? [...existing] : [];
  const filtersEntry = additions.find((entry) => entry.type === 'FILTERS');
  if (!filtersEntry) {
    return [...merged, ...additions];
  }

  const existingFiltersIndex = merged.findIndex(
    (entry) =>
      typeof entry === 'object' &&
      entry !== null &&
      (entry as { type?: string }).type === 'FILTERS',
  );

  if (existingFiltersIndex === -1) {
    merged.push(filtersEntry);
    return merged;
  }

  const current = merged[existingFiltersIndex] as CanvasFiltersContextEntry;
  merged[existingFiltersIndex] = {
    type: 'FILTERS',
    payload: {
      filters: [
        ...(current.payload?.filters ?? []),
        ...filtersEntry.payload.filters,
      ],
    },
  };

  return merged;
}
