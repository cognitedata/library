/**
 * Position RCA canvas layout slots into absolute x/y coordinates.
 */

import type { RcaCanvasLayoutSlot } from '@/services/rcaCanvasLayoutResolver';
import {
  RCA_SUMMARY_TEXT_WIDTH,
  STICKY_WIDTH,
  estimateStickyHeight,
  textAnnotationLayoutHeight,
} from '@/services/rcaCanvasLayoutResolver';
import { DEFAULT_CANVAS_CONFIG } from '@/work_package_backend/config';
import {
  BOX_ANNOTATION_TYPE,
  DEFAULT_BOX_Z_INDEX,
  DEFAULT_POLYLINE_Z_INDEX,
  DEFAULT_RCA_STEP_ARROW_STYLE,
  POLYLINE_ANNOTATION_TYPE,
  TEXT_ANNOTATION_TYPE,
} from '@/work_package_backend/constants';
import {
  CARD_HEIGHT,
  CARD_WIDTH,
  ROW_GAP,
} from '@/work_package_backend/services/canvas-layout';
import type { CanvasItem } from '@/work_package_backend/types';
import { generateUuid } from '@/work_package_backend/utils/uuid';

export const STEP_GAP = 40;
export const STEP_DATA_GAP = 40;
export const STEP_WIDTH = 2 * CARD_WIDTH + STEP_DATA_GAP;
export const ROW_HEADER_GAP = 40;
export const RCA_ROW_GAP = 80;
export const SECTION_GAP = 120;
export const STEP_STICKY_GAP = 40;
export const HYPOTHESIS_LABEL_GAP = 24;
/** Padding inside each RCA hypothesis content box (matches floc asset boxes). */
export const BOX_PADDING = 24;

interface Bounds {
  minX: number;
  minY: number;
  maxX: number;
  maxY: number;
}

function emptyBounds(): Bounds {
  return {
    minX: Number.POSITIVE_INFINITY,
    minY: Number.POSITIVE_INFINITY,
    maxX: Number.NEGATIVE_INFINITY,
    maxY: Number.NEGATIVE_INFINITY,
  };
}

function includeBounds(
  bounds: Bounds,
  x: number,
  y: number,
  w: number,
  h: number,
): void {
  bounds.minX = Math.min(bounds.minX, x);
  bounds.minY = Math.min(bounds.minY, y);
  bounds.maxX = Math.max(bounds.maxX, x + w);
  bounds.maxY = Math.max(bounds.maxY, y + h);
}

function includeItemBounds(bounds: Bounds, item: CanvasItem): void {
  if (item.type === 'CanvasAnnotation') {
    if (item.annotationType === POLYLINE_ANNOTATION_TYPE) return;
    if (item.annotationType === BOX_ANNOTATION_TYPE) return;
    const props = item.properties ?? {};
    const x = typeof props.x === 'number' ? props.x : 0;
    const y = typeof props.y === 'number' ? props.y : 0;
    if (item.annotationType === TEXT_ANNOTATION_TYPE) {
      includeBounds(
        bounds,
        x,
        y,
        RCA_SUMMARY_TEXT_WIDTH,
        textAnnotationLayoutHeight(item),
      );
      return;
    }
    const w = typeof props.width === 'number' ? props.width : CARD_WIDTH;
    const h = typeof props.height === 'number' ? props.height : CARD_HEIGHT;
    includeBounds(bounds, x, y, w, h);
    return;
  }
  includeBounds(
    bounds,
    item.x ?? 0,
    item.y ?? 0,
    item.width ?? CARD_WIDTH,
    item.height ?? CARD_HEIGHT,
  );
}

function createHypothesisBoxAnnotation(
  x: number,
  y: number,
  width: number,
  height: number,
): CanvasItem {
  return {
    type: 'CanvasAnnotation',
    containerId: DEFAULT_CANVAS_CONFIG.canvasAnnotationContainerId,
    annotationType: BOX_ANNOTATION_TYPE,
    properties: {
      x,
      y,
      width,
      height,
      zIndex: DEFAULT_BOX_Z_INDEX,
    },
  };
}

function stickyDimensions(item: CanvasItem): { width: number; height: number } {
  const props = item.properties ?? {};
  const width = typeof props.width === 'number' ? props.width : STICKY_WIDTH;
  const height =
    typeof props.height === 'number'
      ? props.height
      : estimateStickyHeight(String(props.text ?? ''));
  return { width, height };
}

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

function textLabelLayoutHeight(item: CanvasItem): number {
  return textAnnotationLayoutHeight(item);
}

function fdmCardHeight(item: CanvasItem): number {
  return item.height ?? CARD_HEIGHT;
}

function stepDataItemHeight(item: CanvasItem): number {
  if (item.type === 'CanvasAnnotation') {
    return stickyDimensions(item).height;
  }
  return fdmCardHeight(item);
}

function placeFdmItem(
  item: CanvasItem,
  x: number,
  y: number,
): CanvasItem {
  return {
    ...item,
    x,
    y,
    width: item.width ?? CARD_WIDTH,
    height: fdmCardHeight(item),
    maxWidth: item.maxWidth ?? 600,
    maxHeight: item.maxHeight ?? 600,
  };
}

function placeStepDataItem(
  item: CanvasItem,
  x: number,
  y: number,
): CanvasItem {
  if (item.type === 'CanvasAnnotation') {
    const { width, height } = stickyDimensions(item);
    return placeAnnotation(item, x, y, width, height);
  }
  return placeFdmItem(item, x, y);
}

function itemBottom(item: CanvasItem): number {
  if (item.type === 'CanvasAnnotation') {
    const props = item.properties ?? {};
    const y = typeof props.y === 'number' ? props.y : 0;
    if (item.annotationType === TEXT_ANNOTATION_TYPE) {
      return y + textAnnotationLayoutHeight(item);
    }
    const height = typeof props.height === 'number' ? props.height : 0;
    return y + height;
  }
  return (item.y ?? 0) + (item.height ?? CARD_HEIGHT);
}

export function maxBottomOfItems(items: CanvasItem[]): number {
  if (items.length === 0) return 0;
  return Math.max(...items.map(itemBottom));
}

interface StepStickyPlacement {
  stepIndex: number;
  nodeInstanceId: string;
}

function createRcaStepFlowArrow(
  fromStickyId: string,
  toStickyId: string,
): CanvasItem {
  return {
    type: 'CanvasAnnotation',
    containerId: DEFAULT_CANVAS_CONFIG.canvasAnnotationContainerId,
    annotationType: POLYLINE_ANNOTATION_TYPE,
    properties: {
      fromId: fromStickyId,
      toId: toStickyId,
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

function stepColumnHeight(
  sticky: RcaCanvasLayoutSlot | undefined,
  dataSlots: RcaCanvasLayoutSlot[],
  missingDataSlots: RcaCanvasLayoutSlot[] = [],
): number {
  const stickyHeight = sticky
    ? stickyDimensions(sticky.item).height
    : 0;

  const colHeights = [0, 0];
  const byColumn: [RcaCanvasLayoutSlot[], RcaCanvasLayoutSlot[]] = [[], []];
  for (const slot of dataSlots) {
    byColumn[slot.dataColumn ?? 0].push(slot);
  }
  for (let col = 0; col < 2; col++) {
    const columnSlots = [...byColumn[col]].sort(
      (a, b) => (a.dataRow ?? 0) - (b.dataRow ?? 0),
    );
    columnSlots.forEach((slot, index) => {
      if (index > 0) colHeights[col] += ROW_GAP;
      colHeights[col] += stepDataItemHeight(slot.item);
    });
  }

  let missingHeight = 0;
  missingDataSlots.forEach((missingSlot, index) => {
    if (index > 0 || colHeights[0] > 0) {
      missingHeight += STEP_STICKY_GAP;
    }
    missingHeight += stickyDimensions(missingSlot.item).height;
  });

  const leftColumnWithMissing = colHeights[0] + missingHeight;
  const dataHeight = Math.max(leftColumnWithMissing, colHeights[1]);

  if (sticky && dataHeight > 0) {
    return stickyHeight + STEP_STICKY_GAP + dataHeight;
  }
  if (sticky) return stickyHeight + missingHeight;
  return dataHeight;
}

export function layoutRcaCanvasSlots(
  slots: RcaCanvasLayoutSlot[],
  startY = 0,
): CanvasItem[] {
  const placed: CanvasItem[] = [];
  const rowIndices = [...new Set(slots.map((s) => s.rowIndex))].sort(
    (a, b) => a - b,
  );

  let rowY = startY;

  for (const rowIndex of rowIndices) {
    const rowSlots = slots.filter((s) => s.rowIndex === rowIndex);
    const hypothesisLabel = rowSlots.find((s) => s.kind === 'rcaHypothesisLabel');
    const header = rowSlots.find((s) => s.kind === 'rcaHeader');
    const stepIndices = [
      ...new Set(
        rowSlots
          .filter((s) => s.stepIndex !== undefined)
          .map((s) => s.stepIndex as number),
      ),
    ].sort((a, b) => a - b);

    let hypothesisBandHeight = 0;
    if (hypothesisLabel) {
      placed.push(placeTextLabel(hypothesisLabel.item, 0, rowY));
      hypothesisBandHeight =
        textLabelLayoutHeight(hypothesisLabel.item) + HYPOTHESIS_LABEL_GAP;
    }

    const boxY = rowY + hypothesisBandHeight;
    const contentOriginX = BOX_PADDING;
    const contentY = boxY + BOX_PADDING;
    const rowContentItems: CanvasItem[] = [];
    const rowArrows: CanvasItem[] = [];

    let headerHeight = 0;
    if (header) {
      const placedHeader = placeTextLabel(header.item, contentOriginX, contentY);
      rowContentItems.push(placedHeader);
      headerHeight = textAnnotationLayoutHeight(header.item);
    }

    const stepsY = contentY + headerHeight + (header ? ROW_HEADER_GAP : 0);
    let maxStepColumnHeight = 0;
    const stepStickyPlacements: StepStickyPlacement[] = [];

    for (const stepIndex of stepIndices) {
      const stepX = contentOriginX + stepIndex * (STEP_WIDTH + STEP_GAP);
      const sticky = rowSlots.find(
        (s) => s.kind === 'stepSticky' && s.stepIndex === stepIndex,
      );
      const dataSlots = rowSlots.filter(
        (s) => s.kind === 'stepData' && s.stepIndex === stepIndex,
      );
      const missingDataSlots = rowSlots.filter(
        (s) => s.kind === 'stepMissingData' && s.stepIndex === stepIndex,
      );

      let stickyHeight = 0;
      if (sticky) {
        const { width, height } = stickyDimensions(sticky.item);
        const nodeInstanceId = generateUuid();
        const placedSticky = {
          ...placeAnnotation(sticky.item, stepX, stepsY, width, height),
          nodeInstanceId,
        };
        rowContentItems.push(placedSticky);
        stepStickyPlacements.push({ stepIndex, nodeInstanceId });
        stickyHeight = height;
      }

      const dataStartY =
        stepsY + stickyHeight + (sticky ? STEP_STICKY_GAP : 0);

      const colBottoms = [dataStartY, dataStartY];
      const colHasItems = [false, false];
      const orderedDataSlots = [...dataSlots].sort((a, b) => {
        const rowDiff = (a.dataRow ?? 0) - (b.dataRow ?? 0);
        if (rowDiff !== 0) return rowDiff;
        return (a.dataColumn ?? 0) - (b.dataColumn ?? 0);
      });

      for (const dataSlot of orderedDataSlots) {
        const col = dataSlot.dataColumn ?? 0;
        const x = stepX + col * (CARD_WIDTH + STEP_DATA_GAP);
        const y = colHasItems[col] ? colBottoms[col] + ROW_GAP : dataStartY;
        const placedItem = placeStepDataItem(dataSlot.item, x, y);
        rowContentItems.push(placedItem);
        colBottoms[col] = itemBottom(placedItem);
        colHasItems[col] = true;
      }

      // Pin missing-data under the left column only. When the left column is empty
      // (e.g. work-order-only steps), place at dataStartY — never follow the taller
      // right/WO column, or the sticky ends up floating far below the step.
      const missingAnchorY = colHasItems[0] ? colBottoms[0] : dataStartY;
      let missingY = colHasItems[0]
        ? missingAnchorY + STEP_STICKY_GAP
        : dataStartY;
      for (const missingSlot of missingDataSlots) {
        const { width, height } = stickyDimensions(missingSlot.item);
        const placedMissing = placeAnnotation(
          missingSlot.item,
          stepX,
          missingY,
          width,
          height,
        );
        rowContentItems.push(placedMissing);
        missingY = itemBottom(placedMissing) + STEP_STICKY_GAP;
      }

      maxStepColumnHeight = Math.max(
        maxStepColumnHeight,
        stepColumnHeight(sticky, dataSlots, missingDataSlots),
      );
    }

    for (let i = 0; i < stepStickyPlacements.length - 1; i++) {
      const from = stepStickyPlacements[i];
      const to = stepStickyPlacements[i + 1];
      if (to.stepIndex === from.stepIndex + 1) {
        rowArrows.push(
          createRcaStepFlowArrow(from.nodeInstanceId, to.nodeInstanceId),
        );
      }
    }

    const contentHeight =
      headerHeight +
      (header ? ROW_HEADER_GAP : 0) +
      maxStepColumnHeight;

    if (rowContentItems.length > 0) {
      const bounds = emptyBounds();
      for (const item of rowContentItems) {
        includeItemBounds(bounds, item);
      }
      const boxWidth = bounds.maxX - bounds.minX + 2 * BOX_PADDING;
      const boxHeight = bounds.maxY - bounds.minY + 2 * BOX_PADDING;
      // Box first (same order as floc boxes) so it sits behind content.
      placed.push(
        createHypothesisBoxAnnotation(0, boxY, boxWidth, boxHeight),
        ...rowContentItems,
        ...rowArrows,
      );
    }

    const rowHeight =
      hypothesisBandHeight +
      (rowContentItems.length > 0 ? 2 * BOX_PADDING : 0) +
      contentHeight;
    rowY += rowHeight + RCA_ROW_GAP;
  }

  return placed;
}
