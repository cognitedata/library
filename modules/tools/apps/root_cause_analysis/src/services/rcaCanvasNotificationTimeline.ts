/**
 * Horizontal notification timeline between RCA rows and the primary-asset section.
 */

import { NOTIFICATION_VIEW } from '@/services/cdfViews';
import {
  ROW_HEADER_GAP,
  STEP_DATA_GAP,
} from '@/services/rcaCanvasLayoutGeometry';
import {
  estimateStickyHeight,
  textAnnotationItem,
} from '@/services/rcaCanvasLayoutResolver';
import {
  type CatalogInstanceRef,
  type RcaDataCatalog,
} from '@/services/rcaDataCatalog';
import { DEFAULT_CANVAS_CONFIG } from '@/work_package_backend/config';
import {
  DEFAULT_POLYLINE_Z_INDEX,
  DEFAULT_RCA_STEP_ARROW_STYLE,
  NOTIFICATION_FDM_Z_INDEX,
  NOTIFICATION_TIMELINE_TITLE_Z_INDEX,
  POLYLINE_ANNOTATION_TYPE,
} from '@/work_package_backend/constants';
import {
  CARD_WIDTH,
  NOTIFICATION_CARD_HEIGHT,
} from '@/work_package_backend/services/canvas-layout';
import type { CanvasItem } from '@/work_package_backend/types';
import { generateUuid } from '@/work_package_backend/utils/uuid';

export interface NotificationTimelineSectionResult {
  items: CanvasItem[];
  sectionHeight: number;
}

const SECTION_TITLE = 'Notification Timeline';
/** Fusion text labels use px strings; 72pt ≈ 96px at 96dpi — use 72px for the requested display size. */
const SECTION_TITLE_FONT_SIZE = '72px';
const SECTION_TITLE_FILL = 'rgb(0, 128, 0)';
/**
 * Minimum header band matching the legacy sticky-note section (estimateStickyHeight floor).
 * Keeps notification cards at the same Y as before the text-label change so they are not
 * covered by RCA stickies above when vertical layout is tight.
 */
const LEGACY_TIMELINE_HEADER_BAND_HEIGHT = estimateStickyHeight('Notifications');
const NOTIFICATION_GAP = STEP_DATA_GAP;

function parseSourceCreatedTimeMs(ref: CatalogInstanceRef): number {
  const raw = ref.sourceCreatedTime;
  if (typeof raw !== 'string' || !raw.trim()) return Number.POSITIVE_INFINITY;
  const ms = Date.parse(raw);
  return Number.isNaN(ms) ? Number.POSITIVE_INFINITY : ms;
}

export function sortNotificationsBySourceCreatedTime(
  notifications: CatalogInstanceRef[],
): CatalogInstanceRef[] {
  return [...notifications].sort((a, b) => {
    const timeA = parseSourceCreatedTimeMs(a);
    const timeB = parseSourceCreatedTimeMs(b);
    if (timeA !== timeB) return timeA - timeB;
    return a.externalId.localeCompare(b.externalId);
  });
}

function placeTextLabel(item: CanvasItem, x: number, y: number): CanvasItem {
  return {
    ...item,
    properties: {
      ...(item.properties ?? {}),
      x,
      y,
    },
  };
}

function placeNotificationCard(
  ref: CatalogInstanceRef,
  x: number,
  y: number,
  nodeInstanceId: string,
): CanvasItem {
  const config = DEFAULT_CANVAS_CONFIG;
  const view = NOTIFICATION_VIEW;
  return {
    type: 'fdmInstance',
    containerId: config.canvasInstanceContainerId,
    instanceExternalId: ref.externalId,
    instanceSpace: ref.space,
    viewExternalId: view.externalId,
    viewSpace: view.space,
    viewVersion: view.version,
    label: ref.name ?? ref.externalId,
    properties: { zIndex: NOTIFICATION_FDM_Z_INDEX },
    x,
    y,
    width: CARD_WIDTH,
    height: NOTIFICATION_CARD_HEIGHT,
    maxWidth: 600,
    maxHeight: NOTIFICATION_CARD_HEIGHT,
    nodeInstanceId,
  };
}

function createTimelineArrow(fromId: string, toId: string): CanvasItem {
  return {
    type: 'CanvasAnnotation',
    containerId: DEFAULT_CANVAS_CONFIG.canvasAnnotationContainerId,
    annotationType: POLYLINE_ANNOTATION_TYPE,
    properties: {
      fromId,
      toId,
      anchorStartTo: 'right',
      anchorEndTo: 'left',
      vertices: [{ x: 0, y: 0 }],
      startEndType: 'none',
      endEndType: 'arrow',
      style: { ...DEFAULT_RCA_STEP_ARROW_STYLE },
      zIndex: DEFAULT_POLYLINE_Z_INDEX,
    },
  };
}

export function buildNotificationTimelineSection(
  catalog: RcaDataCatalog,
  startY: number,
): NotificationTimelineSectionResult {
  const sorted = sortNotificationsBySourceCreatedTime(catalog.notifications);
  if (sorted.length === 0) {
    return { items: [], sectionHeight: 0 };
  }

  const items: CanvasItem[] = [];
  const headerBandHeight = LEGACY_TIMELINE_HEADER_BAND_HEIGHT;
  items.push(
    placeTextLabel(
      textAnnotationItem(SECTION_TITLE, {}, {
        fontSize: SECTION_TITLE_FONT_SIZE,
        fill: SECTION_TITLE_FILL,
        zIndex: NOTIFICATION_TIMELINE_TITLE_Z_INDEX,
      }),
      0,
      startY,
    ),
  );

  const cardsY = startY + headerBandHeight + ROW_HEADER_GAP;
  const nodeInstanceIds: string[] = [];

  sorted.forEach((notification, index) => {
    const x = index * (CARD_WIDTH + NOTIFICATION_GAP);
    const nodeInstanceId = generateUuid();
    nodeInstanceIds.push(nodeInstanceId);
    items.push(
      placeNotificationCard(notification, x, cardsY, nodeInstanceId),
    );
  });

  for (let i = 0; i < nodeInstanceIds.length - 1; i++) {
    items.push(createTimelineArrow(nodeInstanceIds[i], nodeInstanceIds[i + 1]));
  }

  const sectionHeight =
    headerBandHeight + ROW_HEADER_GAP + NOTIFICATION_CARD_HEIGHT;
  return { items, sectionHeight };
}
