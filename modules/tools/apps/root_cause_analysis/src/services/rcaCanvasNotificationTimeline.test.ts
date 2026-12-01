import { describe, expect, it } from 'vitest';

import { ROW_HEADER_GAP, STEP_DATA_GAP } from './rcaCanvasLayoutGeometry';
import {
  buildNotificationTimelineSection,
  sortNotificationsBySourceCreatedTime,
} from './rcaCanvasNotificationTimeline';

import { DEFAULT_CANVAS_CONFIG } from '@/canvas-builder/config';
import {
  NOTIFICATION_FDM_Z_INDEX,
  NOTIFICATION_TIMELINE_TITLE_Z_INDEX,
  POLYLINE_ANNOTATION_TYPE,
  TEXT_ANNOTATION_TYPE,
} from '@/canvas-builder/constants';
import {
  CARD_WIDTH,
  NOTIFICATION_CARD_HEIGHT,
} from '@/canvas-builder/services/canvas-layout';
import { buildCanvasNodesAndEdges } from '@/canvas-builder/utils/canvas-helpers';
import type { CatalogInstanceRef, RcaDataCatalog } from '@/services/rcaDataCatalog';
import { defined } from '@/test/defined';

function notification(
  externalId: string,
  sourceCreatedTime?: string,
): CatalogInstanceRef {
  return {
    space: 'notif-sp',
    externalId,
    name: externalId,
    ...(sourceCreatedTime ? { sourceCreatedTime } : {}),
  };
}

const baseCatalog: RcaDataCatalog = {
  primaryAsset: { space: 'asset-sp', externalId: 'PRIMARY' },
  assetsAndEquipment: [],
  equipmentTagLinks: [],
  timeSeries: [],
  files: [],
  workOrders: [],
  notifications: [],
  incidents: [],
  limsSamplePoints: [],
  limsResults: [],
};

describe(sortNotificationsBySourceCreatedTime.name, () => {
  it('orders oldest to newest by sourceCreatedTime', () => {
    const sorted = sortNotificationsBySourceCreatedTime([
      notification('n-3', '2024-03-01T00:00:00.000Z'),
      notification('n-1', '2024-01-01T00:00:00.000Z'),
      notification('n-2', '2024-02-01T00:00:00.000Z'),
    ]);

    expect(sorted.map((n) => n.externalId)).toEqual(['n-1', 'n-2', 'n-3']);
  });

  it('places notifications without sourceCreatedTime after dated ones', () => {
    const sorted = sortNotificationsBySourceCreatedTime([
      notification('no-date'),
      notification('dated', '2024-01-01T00:00:00.000Z'),
    ]);

    expect(sorted.map((n) => n.externalId)).toEqual(['dated', 'no-date']);
  });
});

describe(buildNotificationTimelineSection.name, () => {
  it('returns empty section when catalog has no notifications', () => {
    expect(buildNotificationTimelineSection(baseCatalog, 100)).toEqual({
      items: [],
      sectionHeight: 0,
    });
  });

  it('lays out notifications left-to-right below a textAnnotation section title', () => {
    const catalog: RcaDataCatalog = {
      ...baseCatalog,
      notifications: [
        notification('n-new', '2024-03-01T00:00:00.000Z'),
        notification('n-old', '2024-01-01T00:00:00.000Z'),
      ],
    };

    const startY = 200;
    const { items, sectionHeight } = buildNotificationTimelineSection(
      catalog,
      startY,
    );

    const header = items.find(
      (item) =>
        item.type === 'CanvasAnnotation' &&
        item.annotationType === TEXT_ANNOTATION_TYPE,
    );
    expect(header).toBeDefined();
    expect(header?.properties).toMatchObject({
      text: 'Notification Timeline',
      x: 0,
      y: startY,
      zIndex: NOTIFICATION_TIMELINE_TITLE_Z_INDEX,
      style: {
        fontSize: '72px',
        fill: 'rgb(0, 128, 0)',
      },
    });

    const cards = items.filter((item) => item.type === 'fdmInstance');
    expect(cards).toHaveLength(2);
    expect(cards[0]?.instanceExternalId).toBe('n-old');
    expect(cards[1]?.instanceExternalId).toBe('n-new');
    expect(cards[0]?.x).toBe(0);
    expect(cards[1]?.x).toBe(CARD_WIDTH + STEP_DATA_GAP);
    expect(cards[0]?.y).toBe(startY + 200 + ROW_HEADER_GAP);
    expect(cards[0]?.height).toBe(NOTIFICATION_CARD_HEIGHT);
    expect(cards[0]?.properties).toEqual({ zIndex: NOTIFICATION_FDM_Z_INDEX });
    expect(sectionHeight).toBe(200 + ROW_HEADER_GAP + NOTIFICATION_CARD_HEIGHT);

    const arrows = items.filter(
      (item) => item.annotationType === POLYLINE_ANNOTATION_TYPE,
    );
    expect(arrows).toHaveLength(1);
    expect(arrows[0]?.properties?.fromId).toBe(cards[0]?.nodeInstanceId);
    expect(arrows[0]?.properties?.toId).toBe(cards[1]?.nodeInstanceId);
  });

  it('serializes all timeline items to DMS nodes including the text title', () => {
    const { items } = buildNotificationTimelineSection(
      {
        ...baseCatalog,
        notifications: [notification('n-1', '2024-01-01T00:00:00.000Z')],
      },
      500,
    );

    const { nodes } = buildCanvasNodesAndEdges(
      items,
      'canvas-test',
      DEFAULT_CANVAS_CONFIG,
    );

    expect(nodes).toHaveLength(2);
    const titleNode = nodes.find(
      (node) =>
        (node.sources[0].properties as { annotationType?: string })
          .annotationType === TEXT_ANNOTATION_TYPE,
    );
    expect(titleNode).toBeDefined();
    const titleProps = defined(titleNode).sources[0].properties as {
      properties?: { style?: { fontSize?: string; fill?: string } };
    };
    expect(titleProps.properties?.style).toEqual({
      fontSize: '72px',
      fill: 'rgb(0, 128, 0)',
    });
  });
});
