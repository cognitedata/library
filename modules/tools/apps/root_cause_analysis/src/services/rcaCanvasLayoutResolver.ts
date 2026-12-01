/**
 * Resolve LLM layout plans into semantic canvas layout slots with catalog validation.
 */

import {
  EQUIPMENT_TAG_VIEW,
  EQUIPMENT_VIEW,
  FILE_VIEW,
  INCIDENT_VIEW,
  LIMS_RESULT_VIEW,
  LIMS_SAMPLE_POINT_VIEW,
  TIMESERIES_VIEW,
  WORK_ORDER_VIEW,
} from '@/services/cdfViews';
import {
  equipmentTagLinkMap,
  orderFdmCanvasItemsForEquipmentTags,
} from '@/services/rcaCanvasLayoutOrdering';
import type { CanvasFdmResourceType, RcaCanvasLayoutPlan } from '@/services/rcaCanvasLayoutTypes';
import {
  type RcaDataCatalog,
  catalogInstanceKey,
} from '@/services/rcaDataCatalog';
import type { RelatedEntityType } from '@/services/relatedAssets';
import type { ViewRef } from '@/services/views';
import { DEFAULT_CANVAS_CONFIG } from '@/work_package_backend/config';
import {
  DEFAULT_TEXT_FILL,
  DEFAULT_TEXT_FONT_SIZE,
  ENABLE_RCA_CANVAS_STICKY_NOTES,
  RCA_HYPOTHESIS_LABEL_FILL,
  RCA_HYPOTHESIS_LABEL_FONT_SIZE,
  RCA_HYPOTHESIS_LABEL_Z_INDEX,
  RCA_SUMMARY_FONT_SIZE,
  RCA_SUMMARY_Z_INDEX,
  STICKY_NOTE_ANNOTATION_TYPE,
  TEXT_ANNOTATION_TYPE,
  defaultFdmCardProperties,
} from '@/work_package_backend/constants';
import {
  CARD_WIDTH,
  WORK_ORDER_CARD_HEIGHT,
} from '@/work_package_backend/services/canvas-layout';
import type { CanvasItem } from '@/work_package_backend/types';

export type RcaLayoutSlotKind =
  | 'rcaHypothesisLabel'
  | 'rcaHeader'
  | 'stepSticky'
  | 'stepData'
  | 'stepMissingData';

export interface RcaCanvasLayoutSlot {
  rowIndex: number;
  stepIndex?: number;
  kind: RcaLayoutSlotKind;
  dataColumn?: 0 | 1;
  dataRow?: number;
  item: CanvasItem;
}

export interface ResolveLayoutPlanResult {
  slots: RcaCanvasLayoutSlot[];
  warnings: string[];
}

export const STICKY_WIDTH = 560;

export const RCA_SUMMARY_TEXT_WIDTH = 900;
/** Line height multiplier used for layout estimates (not written to Fusion style). */
export const RCA_SUMMARY_LINE_HEIGHT = 1.2;
export const RCA_SUMMARY_PREFIX = 'RCA Summary: ';

/** Average character width as a fraction of font size (proportional sans-serif). */
const AVG_CHAR_WIDTH_RATIO = 0.55;

export function estimateStickyHeight(text: string): number {
  const lines = Math.ceil(text.length / 48);
  return Math.min(800, Math.max(200, 80 + lines * 22));
}

/** Convert a CSS font-size value to pixels (96 dpi). */
export function parseFontSizeToPx(fontSize: string | number): number {
  if (typeof fontSize === 'number') {
    return fontSize;
  }
  const trimmed = fontSize.trim();
  const pxMatch = /^(\d+(?:\.\d+)?)px$/i.exec(trimmed);
  if (pxMatch) {
    return Number(pxMatch[1]);
  }
  const ptMatch = /^(\d+(?:\.\d+)?)pt$/i.exec(trimmed);
  if (ptMatch) {
    return Number(ptMatch[1]) * (96 / 72);
  }
  return 32;
}

export function estimateCharsPerLine(
  maxWidthPx: number,
  fontSize: string | number,
): number {
  const fontSizePx = parseFontSizeToPx(fontSize);
  const avgCharWidth = fontSizePx * AVG_CHAR_WIDTH_RATIO;
  return Math.max(1, Math.floor(maxWidthPx / avgCharWidth));
}

/** Word-wrap plain text to an estimated line width at the given font size. */
export function wrapTextToWidth(
  text: string,
  maxWidthPx: number,
  fontSize: string | number = RCA_SUMMARY_FONT_SIZE,
): string {
  const charsPerLine = estimateCharsPerLine(maxWidthPx, fontSize);
  const lines: string[] = [];

  for (const paragraph of text.split('\n')) {
    if (paragraph.length === 0) {
      lines.push('');
      continue;
    }

    const words = paragraph.split(/\s+/);
    let currentLine = '';

    for (const word of words) {
      const candidate = currentLine ? `${currentLine} ${word}` : word;
      if (candidate.length <= charsPerLine) {
        currentLine = candidate;
        continue;
      }

      if (currentLine) {
        lines.push(currentLine);
        currentLine = '';
      }

      if (word.length <= charsPerLine) {
        currentLine = word;
        continue;
      }

      for (let index = 0; index < word.length; index += charsPerLine) {
        lines.push(word.slice(index, index + charsPerLine));
      }
    }

    if (currentLine) {
      lines.push(currentLine);
    }
  }

  return lines.join('\n');
}

export function estimateWrappedTextHeight(
  text: string,
  maxWidthPx: number,
  fontSize: string | number = RCA_SUMMARY_FONT_SIZE,
  lineHeight: number = RCA_SUMMARY_LINE_HEIGHT,
): number {
  const wrapped = wrapTextToWidth(text, maxWidthPx, fontSize);
  const fontSizePx = parseFontSizeToPx(fontSize);
  const lineCount = Math.max(1, wrapped.split('\n').length);
  return Math.ceil(lineCount * fontSizePx * lineHeight);
}

/** Layout band height for a text label from its fontSize (px/pt string or number). */
export function estimateTextLabelLayoutHeight(
  fontSize: string | number,
  lineHeight = 1.2,
): number {
  return Math.ceil(parseFontSizeToPx(fontSize) * lineHeight);
}

/** Layout height for a placed text annotation (single- or multi-line). */
export function textAnnotationLayoutHeight(item: CanvasItem): number {
  if (
    item.type !== 'CanvasAnnotation' ||
    item.annotationType !== TEXT_ANNOTATION_TYPE
  ) {
    return 0;
  }

  const text = String(item.properties?.text ?? '');
  const style = item.properties?.style;
  const fontSize =
    style &&
    typeof style === 'object' &&
    !Array.isArray(style) &&
    'fontSize' in style
      ? (style as { fontSize?: string | number }).fontSize
      : DEFAULT_TEXT_FONT_SIZE;
  const lineHeight =
    style &&
    typeof style === 'object' &&
    !Array.isArray(style) &&
    'lineHeight' in style &&
    typeof (style as { lineHeight?: number }).lineHeight === 'number'
      ? (style as { lineHeight: number }).lineHeight
      : 1.2;

  const lineCount = Math.max(1, text.split('\n').length);
  return Math.ceil(parseFontSizeToPx(fontSize ?? DEFAULT_TEXT_FONT_SIZE) * lineHeight * lineCount);
}

export function createCanvasCatalogIndex(catalog: RcaDataCatalog) {
  const assets = new Map<string, { type?: string }>();
  const primaryKey = catalogInstanceKey(
    catalog.primaryAsset.space,
    catalog.primaryAsset.externalId,
  );
  assets.set(primaryKey, { type: 'functionalLocation' });

  for (const a of catalog.assetsAndEquipment) {
    assets.set(catalogInstanceKey(a.space, a.externalId), { type: a.type });
  }

  const timeSeries = new Set<string>();
  for (const ts of catalog.timeSeries) {
    timeSeries.add(catalogInstanceKey(ts.space, ts.externalId));
  }

  const files = new Set<string>();
  for (const f of catalog.files) {
    files.add(catalogInstanceKey(f.space, f.externalId));
  }

  const workOrders = new Map<string, { space: string; externalId: string }>();
  for (const wo of catalog.workOrders) {
    const key = catalogInstanceKey(wo.space, wo.externalId);
    workOrders.set(key, { space: wo.space, externalId: wo.externalId });
    workOrders.set(wo.externalId, { space: wo.space, externalId: wo.externalId });
  }

  const incidents = new Set<string>();
  for (const incident of catalog.incidents) {
    incidents.add(catalogInstanceKey(incident.space, incident.externalId));
  }

  const limsSamplePoints = new Set<string>();
  for (const point of catalog.limsSamplePoints) {
    limsSamplePoints.add(catalogInstanceKey(point.space, point.externalId));
  }

  const limsResults = new Set<string>();
  for (const result of catalog.limsResults) {
    limsResults.add(catalogInstanceKey(result.space, result.externalId));
  }

  return { assets, timeSeries, files, workOrders, incidents, limsSamplePoints, limsResults };
}

function agentTypeToEntityType(type?: string): RelatedEntityType | undefined {
  if (!type) return undefined;
  const key = type.toLowerCase().replace(/[\s_-]+/g, '');
  if (key === 'functionallocation' || key === 'floc') return 'floc';
  if (key === 'equipmenttag') return 'equipmentTag';
  if (key === 'equipment') return 'equipment';
  return undefined;
}

export function viewForCatalogAsset(
  space: string,
  externalId: string,
  catalog: RcaDataCatalog,
  index: ReturnType<typeof createCanvasCatalogIndex>,
): ViewRef {
  const key = catalogInstanceKey(space, externalId);
  if (
    key ===
    catalogInstanceKey(
      catalog.primaryAsset.space,
      catalog.primaryAsset.externalId,
    )
  ) {
    return DEFAULT_CANVAS_CONFIG.assetView;
  }

  const meta = index.assets.get(key);
  const entityType = agentTypeToEntityType(meta?.type);
  if (entityType === 'equipment') return EQUIPMENT_VIEW;
  if (entityType === 'equipmentTag') return EQUIPMENT_TAG_VIEW;
  return DEFAULT_CANVAS_CONFIG.assetView;
}

function resolveWorkOrderRef(
  externalId: string,
  index: ReturnType<typeof createCanvasCatalogIndex>,
): { space: string; externalId: string } | null {
  const exact = index.workOrders.get(externalId);
  if (exact) return exact;

  for (const [key, ref] of index.workOrders) {
    if (key.includes(':')) continue;
    if (
      ref.externalId === externalId ||
      ref.externalId.endsWith(externalId) ||
      externalId.endsWith(ref.externalId)
    ) {
      return ref;
    }
  }
  return null;
}

export function buildFdmCanvasItem(
  ref: {
    resourceType: CanvasFdmResourceType;
    space: string;
    externalId: string;
    label?: string;
  },
  catalog: RcaDataCatalog,
  index: ReturnType<typeof createCanvasCatalogIndex>,
  warnings: string[],
): CanvasItem | null {
  const config = DEFAULT_CANVAS_CONFIG;

  if (ref.resourceType === 'workorder') {
    const resolved = resolveWorkOrderRef(ref.externalId, index);
    if (!resolved) {
      warnings.push(`Dropped work order ref not in catalog: ${ref.externalId}`);
      return null;
    }
    const key = catalogInstanceKey(resolved.space, resolved.externalId);
    if (!index.workOrders.has(key) && !index.workOrders.has(resolved.externalId)) {
      warnings.push(`Dropped work order: ${ref.externalId}`);
      return null;
    }
    const view = WORK_ORDER_VIEW;
    return {
      type: 'fdmInstance',
      containerId: config.canvasInstanceContainerId,
      instanceExternalId: resolved.externalId,
      instanceSpace: resolved.space,
      viewExternalId: view.externalId,
      viewSpace: view.space,
      viewVersion: view.version,
      label: ref.label ?? resolved.externalId,
      properties: defaultFdmCardProperties(),
      height: WORK_ORDER_CARD_HEIGHT,
      maxHeight: WORK_ORDER_CARD_HEIGHT,
    };
  }

  const key = catalogInstanceKey(ref.space, ref.externalId);

  if (ref.resourceType === 'timeseries') {
    if (!index.timeSeries.has(key)) {
      warnings.push(`Dropped time series not in catalog: ${key}`);
      return null;
    }
    const view = TIMESERIES_VIEW;
    return {
      type: 'fdmInstance',
      containerId: config.canvasInstanceContainerId,
      instanceExternalId: ref.externalId,
      instanceSpace: ref.space,
      viewExternalId: view.externalId,
      viewSpace: view.space,
      viewVersion: view.version,
      label: ref.label,
      properties: defaultFdmCardProperties(),
    };
  }

  if (ref.resourceType === 'file') {
    if (!index.files.has(key)) {
      warnings.push(`Dropped file not in catalog: ${key}`);
      return null;
    }
    const view = FILE_VIEW;
    return {
      type: 'fdmInstance',
      containerId: config.canvasInstanceContainerId,
      instanceExternalId: ref.externalId,
      instanceSpace: ref.space,
      viewExternalId: view.externalId,
      viewSpace: view.space,
      viewVersion: view.version,
      label: ref.label,
      properties: defaultFdmCardProperties(),
    };
  }

  if (ref.resourceType === 'asset') {
    if (!index.assets.has(key)) {
      warnings.push(`Dropped asset not in catalog: ${key}`);
      return null;
    }
    return buildCatalogAssetCanvasItem(
      ref.space,
      ref.externalId,
      catalog,
      index,
      ref.label,
    );
  }

  if (ref.resourceType === 'incident') {
    if (!index.incidents.has(key)) {
      warnings.push(`Dropped incident not in catalog: ${key}`);
      return null;
    }
    const view = INCIDENT_VIEW;
    return {
      type: 'fdmInstance',
      containerId: config.canvasInstanceContainerId,
      instanceExternalId: ref.externalId,
      instanceSpace: ref.space,
      viewExternalId: view.externalId,
      viewSpace: view.space,
      viewVersion: view.version,
      label: ref.label,
      properties: defaultFdmCardProperties(),
    };
  }

  if (ref.resourceType === 'limssamplepoint') {
    if (!index.limsSamplePoints.has(key)) {
      warnings.push(`Dropped LIMS sample point not in catalog: ${key}`);
      return null;
    }
    const view = LIMS_SAMPLE_POINT_VIEW;
    return {
      type: 'fdmInstance',
      containerId: config.canvasInstanceContainerId,
      instanceExternalId: ref.externalId,
      instanceSpace: ref.space,
      viewExternalId: view.externalId,
      viewSpace: view.space,
      viewVersion: view.version,
      label: ref.label,
      properties: defaultFdmCardProperties(),
    };
  }

  if (ref.resourceType === 'limsresult') {
    if (!index.limsResults.has(key)) {
      warnings.push(`Dropped LIMS result not in catalog: ${key}`);
      return null;
    }
    const view = LIMS_RESULT_VIEW;
    return {
      type: 'fdmInstance',
      containerId: config.canvasInstanceContainerId,
      instanceExternalId: ref.externalId,
      instanceSpace: ref.space,
      viewExternalId: view.externalId,
      viewSpace: view.space,
      viewVersion: view.version,
      label: ref.label,
      properties: defaultFdmCardProperties(),
    };
  }

  return null;
}

export function buildCatalogAssetCanvasItem(
  space: string,
  externalId: string,
  catalog: RcaDataCatalog,
  index: ReturnType<typeof createCanvasCatalogIndex>,
  label?: string,
): CanvasItem {
  const config = DEFAULT_CANVAS_CONFIG;
  const view = viewForCatalogAsset(space, externalId, catalog, index);
  const assetMeta = catalog.assetsAndEquipment.find(
    (a) => a.space === space && a.externalId === externalId,
  );

  return {
    type: 'fdmInstance',
    containerId: config.canvasInstanceContainerId,
    instanceExternalId: externalId,
    instanceSpace: space,
    viewExternalId: view.externalId,
    viewSpace: view.space,
    viewVersion: view.version,
    label: label ?? assetMeta?.name ?? externalId,
    properties: defaultFdmCardProperties(),
  };
}

export function stickyNoteItem(text: string, width = STICKY_WIDTH): CanvasItem {
  const height = estimateStickyHeight(text);
  return {
    type: 'CanvasAnnotation',
    containerId: DEFAULT_CANVAS_CONFIG.canvasAnnotationContainerId,
    annotationType: STICKY_NOTE_ANNOTATION_TYPE,
    properties: {
      text,
      width,
      height,
    },
  };
}

export function formatRcaHypothesisLabel(hypothesisNumber: number): string {
  return `RCA Hypothesis ${hypothesisNumber}`;
}

export function createRcaHypothesisLabelItem(hypothesisNumber: number): CanvasItem {
  return textAnnotationItem(formatRcaHypothesisLabel(hypothesisNumber), {}, {
    fontSize: RCA_HYPOTHESIS_LABEL_FONT_SIZE,
    fill: RCA_HYPOTHESIS_LABEL_FILL,
    zIndex: RCA_HYPOTHESIS_LABEL_Z_INDEX,
  });
}

export function textAnnotationItem(
  text: string,
  layout: { x?: number; y?: number } = {},
  options?: {
    fontSize?: string | number;
    fill?: string;
    lineHeight?: number;
    zIndex?: number;
  },
): CanvasItem {
  return {
    type: 'CanvasAnnotation',
    containerId: DEFAULT_CANVAS_CONFIG.canvasAnnotationContainerId,
    annotationType: TEXT_ANNOTATION_TYPE,
    properties: {
      text,
      x: layout.x ?? 0,
      y: layout.y ?? 0,
      ...(options?.zIndex !== undefined ? { zIndex: options.zIndex } : {}),
      style: {
        fontSize: options?.fontSize ?? DEFAULT_TEXT_FONT_SIZE,
        fill: options?.fill ?? DEFAULT_TEXT_FILL,
        ...(options?.lineHeight !== undefined
          ? { lineHeight: options.lineHeight }
          : {}),
      },
    },
  };
}

function isWorkOrderCanvasItem(item: CanvasItem): boolean {
  return (
    item.type === 'fdmInstance' &&
    item.viewExternalId === WORK_ORDER_VIEW.externalId
  );
}

function pushStepDataGridSlots(
  slots: RcaCanvasLayoutSlot[],
  rowIndex: number,
  stepIndex: number,
  items: CanvasItem[],
): void {
  items.forEach((item, dataIndex) => {
    slots.push({
      rowIndex,
      stepIndex,
      kind: 'stepData',
      dataColumn: (dataIndex % 2) as 0 | 1,
      dataRow: Math.floor(dataIndex / 2),
      item,
    });
  });
}

function pushStepDataSplitColumns(
  slots: RcaCanvasLayoutSlot[],
  rowIndex: number,
  stepIndex: number,
  primaryItems: CanvasItem[],
  workOrderItems: CanvasItem[],
): void {
  primaryItems.forEach((item, dataRow) => {
    slots.push({
      rowIndex,
      stepIndex,
      kind: 'stepData',
      dataColumn: 0,
      dataRow,
      item,
    });
  });
  workOrderItems.forEach((item, dataRow) => {
    slots.push({
      rowIndex,
      stepIndex,
      kind: 'stepData',
      dataColumn: 1,
      dataRow,
      item,
    });
  });
}

export function formatStepStickyText(
  stepNumber: number,
  question: string,
  answer: string,
): string {
  return [`Why ${stepNumber}: ${question}`, `A: ${answer}`].join('\n');
}

function formatBulletedStickyText(header: string, items: string[]): string {
  return [header, ...items.map((item) => `• ${item}`)].join('\n');
}

function formatRcaHeaderText(
  stickyText: string,
  rootCauseStatement?: string,
): string {
  const summary = stickyText.trim();
  const rootCause = rootCauseStatement?.trim();
  if (summary && rootCause) {
    return `${summary}\n\n${rootCause}`;
  }
  return summary || rootCause || '';
}

export function formatRcaSummaryText(
  stickyText: string,
  rootCauseStatement?: string,
): string {
  return `${RCA_SUMMARY_PREFIX}${formatRcaHeaderText(stickyText, rootCauseStatement)}`;
}

export function rcaSummaryTextAnnotationItem(
  stickyText: string,
  rootCauseStatement?: string,
): CanvasItem {
  const fullText = formatRcaSummaryText(stickyText, rootCauseStatement);
  const wrappedText = wrapTextToWidth(
    fullText,
    RCA_SUMMARY_TEXT_WIDTH,
    RCA_SUMMARY_FONT_SIZE,
  );

  return textAnnotationItem(wrappedText, {}, {
    fontSize: RCA_SUMMARY_FONT_SIZE,
    zIndex: RCA_SUMMARY_Z_INDEX,
  });
}

export function resolveLayoutPlan(
  plan: RcaCanvasLayoutPlan,
  catalog: RcaDataCatalog,
): ResolveLayoutPlanResult {
  const warnings: string[] = [];
  const index = createCanvasCatalogIndex(catalog);
  const slots: RcaCanvasLayoutSlot[] = [];
  const equipmentToTag = equipmentTagLinkMap(catalog.equipmentTagLinks);

  const sortedRcas = [...plan.rcas].sort(
    (a, b) => a.groupNumber - b.groupNumber,
  );

  sortedRcas.forEach((rca, rowIndex) => {
    slots.push({
      rowIndex,
      kind: 'rcaHypothesisLabel',
      item: createRcaHypothesisLabelItem(rowIndex + 1),
    });

    if (rca.stickyNote?.text || rca.rootCauseStatement) {
      slots.push({
        rowIndex,
        kind: 'rcaHeader',
        item: rcaSummaryTextAnnotationItem(
          // rca.stickyNote?.text ?? '',
          rca.rootCauseStatement ?? '',
        ),
      });
    }

    const sortedSteps = [...rca.steps].sort(
      (a, b) => a.stepNumber - b.stepNumber,
    );

    sortedSteps.forEach((step, stepIndex) => {
      const hasTextOnlyEvidence =
        (step.textOnlyEvidence?.length ?? 0) > 0;
      const hasMissingData = (step.missingData?.length ?? 0) > 0;

      if (ENABLE_RCA_CANVAS_STICKY_NOTES) {
        slots.push({
          rowIndex,
          stepIndex,
          kind: 'stepSticky',
          item: stickyNoteItem(
            formatStepStickyText(step.stepNumber, step.question, step.answer),
          ),
        });
      } else if (hasTextOnlyEvidence || hasMissingData) {
        warnings.push(
          `RCA ${rca.groupNumber} step ${step.stepNumber}: sticky notes skipped (ENABLE_RCA_CANVAS_STICKY_NOTES is false)`,
        );
      }

      const stepItems: CanvasItem[] = [];
      for (const ref of step.fdmRefs) {
        const item = buildFdmCanvasItem(ref, catalog, index, warnings);
        if (item) stepItems.push(item);
      }

      const orderedItems = orderFdmCanvasItemsForEquipmentTags(
        stepItems,
        equipmentToTag,
      );

      const workOrderItems = orderedItems.filter(isWorkOrderCanvasItem);
      const primaryItems = orderedItems.filter(
        (item) => !isWorkOrderCanvasItem(item),
      );

      if (ENABLE_RCA_CANVAS_STICKY_NOTES) {
        if (hasTextOnlyEvidence && step.textOnlyEvidence) {
          primaryItems.push(
            stickyNoteItem(
              formatBulletedStickyText(
                'Other evidence:',
                step.textOnlyEvidence,
              ),
              CARD_WIDTH,
            ),
          );
        }
      }

      if (workOrderItems.length > 0) {
        pushStepDataSplitColumns(
          slots,
          rowIndex,
          stepIndex,
          primaryItems,
          workOrderItems,
        );
      } else {
        pushStepDataGridSlots(slots, rowIndex, stepIndex, primaryItems);
      }

      if (
        ENABLE_RCA_CANVAS_STICKY_NOTES &&
        hasMissingData &&
        step.missingData
      ) {
        slots.push({
          rowIndex,
          stepIndex,
          kind: 'stepMissingData',
          item: stickyNoteItem(
            formatBulletedStickyText('Missing data:', step.missingData),
            CARD_WIDTH,
          ),
        });
      }
    });
  });

  return { slots, warnings };
}
