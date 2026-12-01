/**
 * Column layout and overlap detection for industrial canvas items.
 */

import type { CogniteClient } from '@cognite/sdk';


import {
  CANVAS_ANNOTATION_VIEW_ID,
  CANVAS_INSTANCE_VIEW_ID,
} from '../config';
import type { CanvasItem } from '../types';
import { extractInstanceProperties } from '../utils/cdf-helpers';

import { cdfTaskRunner } from '@/shared/utils/semaphore';

export const COLUMN_WIDTH = 600;
export const COLUMN_GAP = 80;
export const ROW_GAP = 40;
export const CARD_WIDTH = 600;
export const CARD_HEIGHT = 400;
export const NOTIFICATION_CARD_HEIGHT = 600;
export const WORK_ORDER_CARD_HEIGHT = 600;
export const LAYOUT_GAP = 40;

export interface LayoutRect {
  x: number;
  y: number;
  width: number;
  height: number;
}

export interface ColumnLayoutEntry {
  columnIndex: number;
  item: CanvasItem;
}

function rectsOverlap(a: LayoutRect, b: LayoutRect, gap = LAYOUT_GAP): boolean {
  return (
    a.x < b.x + b.width + gap &&
    a.x + a.width + gap > b.x &&
    a.y < b.y + b.height + gap &&
    a.y + a.height + gap > b.y
  );
}

function overlapsAny(
  candidate: LayoutRect,
  existing: LayoutRect[],
  gap = LAYOUT_GAP,
): boolean {
  return existing.some((r) => rectsOverlap(candidate, r, gap));
}

function itemDimensions(item: CanvasItem): { width: number; height: number } {
  if (item.type === 'CanvasAnnotation') {
    const props = item.properties ?? {};
    const w = typeof props.width === 'number' ? props.width : 280;
    const h = typeof props.height === 'number' ? props.height : 160;
    return { width: w, height: h };
  }
  return {
    width: item.width ?? CARD_WIDTH,
    height: item.height ?? CARD_HEIGHT,
  };
}

function rectFromPlacedItem(item: CanvasItem): LayoutRect {
  if (item.type === 'CanvasAnnotation') {
    const props = item.properties ?? {};
    const x = typeof props.x === 'number' ? props.x : 0;
    const y = typeof props.y === 'number' ? props.y : 0;
    const { width, height } = itemDimensions(item);
    return { x, y, width, height };
  }
  return {
    x: item.x ?? 0,
    y: item.y ?? 0,
    width: item.width ?? CARD_WIDTH,
    height: item.height ?? CARD_HEIGHT,
  };
}

function extractRectFromViewProps(
  props: Record<string, unknown>,
  defaultWidth: number,
  defaultHeight: number,
): LayoutRect | null {
  const x = typeof props.x === 'number' ? props.x : undefined;
  const y = typeof props.y === 'number' ? props.y : undefined;
  const width = typeof props.width === 'number' ? props.width : defaultWidth;
  const height = typeof props.height === 'number' ? props.height : defaultHeight;

  if (x !== undefined && y !== undefined) {
    return { x, y, width, height };
  }

  const nested = props.properties;
  if (nested && typeof nested === 'object') {
    const p = nested as Record<string, unknown>;
    const nx = typeof p.x === 'number' ? p.x : undefined;
    const ny = typeof p.y === 'number' ? p.y : undefined;
    const nw = typeof p.width === 'number' ? p.width : width;
    const nh = typeof p.height === 'number' ? p.height : height;
    if (nx !== undefined && ny !== undefined) {
      return { x: nx, y: ny, width: nw, height: nh };
    }
  }

  return null;
}

function extractRectFromNode(node: {
  properties?: unknown;
}): LayoutRect | null {
  const fdmProps = extractInstanceProperties(node, CANVAS_INSTANCE_VIEW_ID);
  const fdmRect = extractRectFromViewProps(fdmProps, CARD_WIDTH, CARD_HEIGHT);
  if (fdmRect) return fdmRect;

  const annProps = extractInstanceProperties(node, CANVAS_ANNOTATION_VIEW_ID);
  return extractRectFromViewProps(annProps, 280, 160);
}

/**
 * Load bounding rectangles of existing canvas child nodes.
 */
export async function loadExistingCanvasRects(
  client: CogniteClient,
  canvasId: string,
): Promise<LayoutRect[]> {
  const rects: LayoutRect[] = [];
  let cursor: string | undefined;

  do {
    const response = await cdfTaskRunner.schedule(() =>
      client.instances.list({
        instanceType: 'node',
        filter: {
          prefix: {
            property: ['node', 'externalId'],
            value: `${canvasId}_`,
          },
        },
        limit: 1000,
        cursor,
      }),
    );

    for (const node of response.items ?? []) {
      const rect = extractRectFromNode(node);
      if (rect) rects.push(rect);
    }
    cursor = response.nextCursor;
  } while (cursor);

  return rects;
}

/**
 * Assign x/y/width/height in columns; mutates items in place.
 */
export function layoutItemsInColumns(
  entries: ColumnLayoutEntry[],
  existingRects: LayoutRect[],
): CanvasItem[] {
  const occupied = [...existingRects];
  const columnY = new Map<number, number>();
  const result: CanvasItem[] = [];

  const maxColumn = entries.reduce(
    (max, e) => Math.max(max, e.columnIndex),
    0,
  );

  for (let col = 0; col <= maxColumn; col++) {
    columnY.set(col, 0);
  }

  for (const entry of entries) {
    const { width, height } = itemDimensions(entry.item);
    const col = entry.columnIndex;
    let y = columnY.get(col) ?? 0;
    const x = col * (COLUMN_WIDTH + COLUMN_GAP);

    const candidate: LayoutRect = { x, y, width, height };
    while (overlapsAny(candidate, occupied)) {
      y += ROW_GAP + 80;
      candidate.y = y;
    }

    columnY.set(col, y + height + ROW_GAP);

    if (entry.item.type === 'CanvasAnnotation') {
      const props = { ...(entry.item.properties ?? {}) };
      props.x = x;
      props.y = y;
      props.width = width;
      props.height = height;
      const placed: CanvasItem = {
        ...entry.item,
        properties: props,
      };
      result.push(placed);
      occupied.push(rectFromPlacedItem(placed));
    } else {
      const placed: CanvasItem = {
        ...entry.item,
        x,
        y,
        width,
        height,
        maxWidth: entry.item.maxWidth ?? 600,
        maxHeight: entry.item.maxHeight ?? 600,
      };
      result.push(placed);
      occupied.push(rectFromPlacedItem(placed));
    }
  }

  return result;
}
