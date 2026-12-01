/**
 * Incident summary band at the top of a new RCA industrial canvas.
 *
 * Places the problem statement sticky first, followed by the intake
 * notification (when present) and primary asset so investigation context
 * is visible before 5-whys pathways.
 */

import { NOTIFICATION_VIEW } from '@/services/cdfViews';
import {
  HYPOTHESIS_LABEL_GAP,
  STEP_DATA_GAP,
} from '@/services/rcaCanvasLayoutGeometry';
import {
  STICKY_WIDTH,
  buildCatalogAssetCanvasItem,
  createCanvasCatalogIndex,
  estimateStickyHeight,
  stickyNoteItem,
  textAnnotationItem,
  textAnnotationLayoutHeight,
} from '@/services/rcaCanvasLayoutResolver';
import type { RcaDataCatalog } from '@/services/rcaDataCatalog';
import type {
  StartingPointData,
  StartingPointNotification,
} from '@/types/startingPoint';
import { DEFAULT_CANVAS_CONFIG } from '@/work_package_backend/config';
import {
  DEFAULT_FDM_CARD_Z_INDEX,
  NOTIFICATION_FDM_Z_INDEX,
  NOTIFICATION_TIMELINE_TITLE_Z_INDEX,
} from '@/work_package_backend/constants';
import {
  CARD_HEIGHT,
  CARD_WIDTH,
  NOTIFICATION_CARD_HEIGHT,
} from '@/work_package_backend/services/canvas-layout';
import type { CanvasItem } from '@/work_package_backend/types';

export type RcaCanvasStartingPoint = Partial<StartingPointData>;

export interface StartingPointSectionResult {
  items: CanvasItem[];
  sectionHeight: number;
}

const SECTION_TITLE = 'Incident Summary';
const PROBLEM_STATEMENT_PREFIX = 'Problem Statement:\n';
const SECTION_TITLE_FONT_SIZE = '72px';
const SECTION_TITLE_FILL = 'rgb(0, 128, 0)';

export function buildStartingPointSection(
  catalog: RcaDataCatalog,
  startingPoint: RcaCanvasStartingPoint,
  startY: number,
): StartingPointSectionResult {
  const items: CanvasItem[] = [];
  const titleItem = textAnnotationItem(SECTION_TITLE, {}, {
    fontSize: SECTION_TITLE_FONT_SIZE,
    fill: SECTION_TITLE_FILL,
    zIndex: NOTIFICATION_TIMELINE_TITLE_Z_INDEX,
  });
  const headerHeight = textAnnotationLayoutHeight(titleItem);
  const cardsY = startY + headerHeight + HYPOTHESIS_LABEL_GAP;

  items.push(placeTextLabel(titleItem, 0, startY));

  let colX = 0;
  let rowHeight = CARD_HEIGHT;

  const problemDescription = startingPoint.problemDescription?.trim() ?? '';
  if (problemDescription) {
    const stickyText = `${PROBLEM_STATEMENT_PREFIX}${problemDescription}`;
    const sticky = stickyNoteItem(stickyText, STICKY_WIDTH);
    const stickyHeight = estimateStickyHeight(stickyText);
    items.push(placeStickyItem(sticky, colX, cardsY, STICKY_WIDTH, stickyHeight));
    colX += STICKY_WIDTH + STEP_DATA_GAP;
    rowHeight = Math.max(rowHeight, stickyHeight);
  }

  const notification = startingPoint.notification;
  if (notification) {
    items.push(
      placeNotificationCard(notification, colX, cardsY),
    );
    colX += CARD_WIDTH + STEP_DATA_GAP;
    rowHeight = Math.max(rowHeight, NOTIFICATION_CARD_HEIGHT);
  }

  const index = createCanvasCatalogIndex(catalog);
  const asset = catalog.primaryAsset;
  const assetItem = buildCatalogAssetCanvasItem(
    asset.space,
    asset.externalId,
    catalog,
    index,
    asset.name,
  );
  items.push(placeFdmItem(assetItem, colX, cardsY, CARD_HEIGHT));
  colX += CARD_WIDTH + STEP_DATA_GAP;
  rowHeight = Math.max(rowHeight, CARD_HEIGHT);

  return {
    items,
    sectionHeight: headerHeight + HYPOTHESIS_LABEL_GAP + rowHeight,
  };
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

function placeFdmItem(
  item: CanvasItem,
  x: number,
  y: number,
  height: number,
): CanvasItem {
  const existingProps = item.properties ?? {};
  const zIndex =
    typeof existingProps.zIndex === 'number'
      ? existingProps.zIndex
      : DEFAULT_FDM_CARD_Z_INDEX;

  return {
    ...item,
    x,
    y,
    width: CARD_WIDTH,
    height,
    maxWidth: 600,
    maxHeight: 600,
    properties: { ...existingProps, zIndex },
  };
}

function placeNotificationCard(
  notification: StartingPointNotification,
  x: number,
  y: number,
): CanvasItem {
  const view = NOTIFICATION_VIEW;
  return {
    type: 'fdmInstance',
    containerId: DEFAULT_CANVAS_CONFIG.canvasInstanceContainerId,
    instanceExternalId: notification.externalId,
    instanceSpace: notification.space,
    viewExternalId: view.externalId,
    viewSpace: view.space,
    viewVersion: view.version,
    label: notification.title || notification.externalId,
    properties: { zIndex: NOTIFICATION_FDM_Z_INDEX },
    x,
    y,
    width: CARD_WIDTH,
    height: NOTIFICATION_CARD_HEIGHT,
    maxWidth: 600,
    maxHeight: NOTIFICATION_CARD_HEIGHT,
  };
}

function placeStickyItem(
  item: CanvasItem,
  x: number,
  y: number,
  width: number,
  height: number,
): CanvasItem {
  return {
    ...item,
    properties: {
      ...(item.properties ?? {}),
      x,
      y,
      width,
      height,
    },
  };
}
