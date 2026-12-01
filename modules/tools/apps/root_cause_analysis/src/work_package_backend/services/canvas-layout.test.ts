import { describe, expect, it, vi } from 'vitest';

import type { CanvasItem } from '../types';

import {
  CARD_HEIGHT,
  CARD_WIDTH,
  COLUMN_GAP,
  COLUMN_WIDTH,
  layoutItemsInColumns,
  loadExistingCanvasRects,
} from './canvas-layout';

import { cdfTaskRunner } from '@/shared/utils/semaphore';

vi.spyOn(cdfTaskRunner, 'schedule').mockImplementation((task) => task());

describe(layoutItemsInColumns.name, () => {
  it('places items in separate columns without overlap', () => {
    const entries = [
      {
        columnIndex: 0,
        item: {
          type: 'fdmInstance' as const,
          containerId: 'FdmInstanceContainerReference',
          instanceExternalId: 'a1',
          instanceSpace: 'sp',
        },
      },
      {
        columnIndex: 1,
        item: {
          type: 'fdmInstance' as const,
          containerId: 'FdmInstanceContainerReference',
          instanceExternalId: 'a2',
          instanceSpace: 'sp',
        },
      },
    ];

    const placed = layoutItemsInColumns(entries, []);
    expect(placed).toHaveLength(2);
    expect(placed[0].x).toBe(0);
    expect(placed[1].x).toBe(COLUMN_WIDTH + COLUMN_GAP);
    expect(placed[0].y).toBe(0);
    expect(placed[1].y).toBe(0);

    const r0 = placed[0] as CanvasItem & { width: number; height: number };
    const r1 = placed[1] as CanvasItem & { width: number; height: number };
    expect(r0.width).toBe(CARD_WIDTH);
    expect(r0.height).toBe(CARD_HEIGHT);
    expect(r1.width).toBe(CARD_WIDTH);
  });

  it('stacks items vertically within a column', () => {
    const entries = [
      {
        columnIndex: 0,
        item: {
          type: 'fdmInstance' as const,
          containerId: 'FdmInstanceContainerReference',
        },
      },
      {
        columnIndex: 0,
        item: {
          type: 'fdmInstance' as const,
          containerId: 'FdmInstanceContainerReference',
        },
      },
    ];

    const placed = layoutItemsInColumns(entries, []);
    expect(placed[0].y).toBe(0);
    expect((placed[1].y ?? 0) > (placed[0].y ?? 0) + CARD_HEIGHT).toBe(true);
  });

  it('places CanvasAnnotation items using properties coordinates', () => {
    const placed = layoutItemsInColumns(
      [
        {
          columnIndex: 0,
          item: {
            type: 'CanvasAnnotation',
            containerId: 'ann',
            annotationType: 'stickyAnnotation',
            properties: { text: 'Note', width: 300, height: 120 },
          },
        },
      ],
      [],
    );

    expect(placed[0]?.properties?.x).toBe(0);
    expect(placed[0]?.properties?.y).toBe(0);
    expect(placed[0]?.properties?.width).toBe(300);
    expect(placed[0]?.properties?.height).toBe(120);
  });

  it('avoids overlap with existing rectangles', () => {
    const placed = layoutItemsInColumns(
      [
        {
          columnIndex: 0,
          item: {
            type: 'fdmInstance' as const,
            containerId: 'FdmInstanceContainerReference',
          },
        },
      ],
      [{ x: 0, y: 0, width: CARD_WIDTH, height: CARD_HEIGHT }],
    );

    expect(placed[0]?.y).toBeGreaterThan(0);
  });
});

describe(loadExistingCanvasRects.name, () => {
  it('loads bounding rectangles from canvas child nodes', async () => {
    const list = vi
      .fn()
      .mockResolvedValueOnce({
        items: [
          {
            properties: {
              cdf_industrial_canvas: {
                'FdmInstanceContainerReference/v1': {
                  x: 10,
                  y: 20,
                  width: 400,
                  height: 300,
                },
              },
            },
          },
        ],
        nextCursor: undefined,
      });

    const client = {
      instances: { list },
    } as never;

    const rects = await loadExistingCanvasRects(client, 'canvas-1');

    expect(list).toHaveBeenCalledWith(
      expect.objectContaining({
        filter: {
          prefix: {
            property: ['node', 'externalId'],
            value: 'canvas-1_',
          },
        },
      }),
    );
    expect(rects).toEqual([{ x: 10, y: 20, width: 400, height: 300 }]);
  });
});
