/**
 * LIMS results section grouped by sample point on the industrial canvas.
 */

import { LIMS_RESULT_VIEW, LIMS_SAMPLE_POINT_VIEW } from '@/services/cdfViews';
import {
  ROW_HEADER_GAP,
  RCA_ROW_GAP,
  STEP_DATA_GAP,
} from '@/services/rcaCanvasLayoutGeometry';
import {
  STICKY_WIDTH,
  estimateStickyHeight,
  stickyNoteItem,
} from '@/services/rcaCanvasLayoutResolver';
import {
  type LimsCatalogInstanceRef,
  type RcaDataCatalog,
  groupLimsResultsBySamplePoint,
} from '@/services/rcaDataCatalog';
import { DEFAULT_CANVAS_CONFIG } from '@/work_package_backend/config';
import { DEFAULT_FDM_CARD_Z_INDEX } from '@/work_package_backend/constants';
import {
  CARD_HEIGHT,
  CARD_WIDTH,
} from '@/work_package_backend/services/canvas-layout';
import type { CanvasItem } from '@/work_package_backend/types';

export interface LimsResultsSectionResult {
  items: CanvasItem[];
  sectionHeight: number;
}

const SECTION_TITLE = 'LIMS results';
const RESULT_GAP = STEP_DATA_GAP;
const SUBHEADER_WIDTH = 280;

function placeAnnotation(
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

function resultLabel(result: LimsCatalogInstanceRef): string {
  const base = result.name ?? result.externalId;
  if (result.outOfRange === true || result.onSpec === false) {
    return `${base} (OOS)`;
  }
  return base;
}

function placeLimsResultCard(
  ref: LimsCatalogInstanceRef,
  x: number,
  y: number,
): CanvasItem {
  const config = DEFAULT_CANVAS_CONFIG;
  const view = LIMS_RESULT_VIEW;
  return {
    type: 'fdmInstance',
    containerId: config.canvasInstanceContainerId,
    instanceExternalId: ref.externalId,
    instanceSpace: ref.space,
    viewExternalId: view.externalId,
    viewSpace: view.space,
    viewVersion: view.version,
    label: resultLabel(ref),
    properties: { zIndex: DEFAULT_FDM_CARD_Z_INDEX },
    x,
    y,
    width: CARD_WIDTH,
    height: CARD_HEIGHT,
    maxWidth: 600,
    maxHeight: CARD_HEIGHT,
  };
}

function placeSamplePointCard(
  name: string,
  space: string,
  externalId: string,
  x: number,
  y: number,
  width: number,
  height: number,
): CanvasItem {
  const config = DEFAULT_CANVAS_CONFIG;
  const view = LIMS_SAMPLE_POINT_VIEW;
  return {
    type: 'fdmInstance',
    containerId: config.canvasInstanceContainerId,
    instanceExternalId: externalId,
    instanceSpace: space,
    viewExternalId: view.externalId,
    viewSpace: view.space,
    viewVersion: view.version,
    label: name,
    properties: { zIndex: DEFAULT_FDM_CARD_Z_INDEX },
    x,
    y,
    width,
    height,
    maxWidth: 600,
    maxHeight: height,
  };
}

export function buildLimsResultsSection(
  catalog: RcaDataCatalog,
  startY: number,
): LimsResultsSectionResult {
  const groups = groupLimsResultsBySamplePoint(catalog).filter(
    (group) => group.results.length > 0,
  );
  if (groups.length === 0) {
    return { items: [], sectionHeight: 0 };
  }

  const items: CanvasItem[] = [];
  let currentY = startY;
  const headerHeight = estimateStickyHeight(SECTION_TITLE);
  items.push(
    placeAnnotation(
      stickyNoteItem(SECTION_TITLE, STICKY_WIDTH),
      0,
      currentY,
      STICKY_WIDTH,
      headerHeight,
    ),
  );
  currentY += headerHeight + ROW_HEADER_GAP;

  for (const group of groups) {
    const pointLabel =
      group.samplePoint.name ?? group.samplePoint.externalId;
    const subHeaderHeight = estimateStickyHeight(pointLabel);
    items.push(
      placeSamplePointCard(
        pointLabel,
        group.samplePoint.space,
        group.samplePoint.externalId,
        0,
        currentY,
        SUBHEADER_WIDTH,
        subHeaderHeight,
      ),
    );

    const resultsY = currentY;
    const resultsStartX = SUBHEADER_WIDTH + RESULT_GAP;
    group.results.forEach((result, index) => {
      const x = resultsStartX + index * (CARD_WIDTH + RESULT_GAP);
      items.push(placeLimsResultCard(result, x, resultsY));
    });

    const rowHeight = Math.max(subHeaderHeight, CARD_HEIGHT);
    currentY += rowHeight + RCA_ROW_GAP;
  }

  const sectionHeight = currentY - startY - RCA_ROW_GAP;
  return { items, sectionHeight };
}
