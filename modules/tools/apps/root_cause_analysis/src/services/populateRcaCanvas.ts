/**
 * Populate an RCA industrial canvas from report evidence groupings.
 */

import type { CogniteClient } from '@cognite/sdk';

import {
  populateProgressStep,
  type RcaCanvasExportProgress,
} from '@/services/rcaCanvasExportProgress';
import {
  SECTION_GAP,
  layoutRcaCanvasSlots,
  maxBottomOfItems,
} from '@/services/rcaCanvasLayoutGeometry';
import { generateRcaCanvasLayoutPlan } from '@/services/rcaCanvasLayoutLLM';
import { resolveLayoutPlan } from '@/services/rcaCanvasLayoutResolver';
import { buildLimsResultsSection } from '@/services/rcaCanvasLimsSection';
import { buildNotificationTimelineSection } from '@/services/rcaCanvasNotificationTimeline';
import { buildPrimaryAssetSection } from '@/services/rcaCanvasPrimarySection';
import {
  buildStartingPointSection,
  type RcaCanvasStartingPoint,
} from '@/services/rcaCanvasStartingPointSection';
import { selectSupplementaryTimeSeries } from '@/services/rcaCanvasTimeSeriesSelectionLLM';
import type { RcaDataCatalog } from '@/services/rcaDataCatalog';
import {
  DEFAULT_CANVAS_CONFIG,
  appendPlacedCanvasItems,
} from '@/work_package_backend';
import type { CanvasItem } from '@/work_package_backend/types';

export interface PopulateRcaCanvasInput {
  rcaText: string;
  catalog: RcaDataCatalog;
  startingPoint?: RcaCanvasStartingPoint;
  onProgress?: (progress: RcaCanvasExportProgress) => void;
}

export interface PopulateRcaCanvasResult {
  itemsPlaced: number;
  nodesWritten: number;
  warnings: string[];
}

function buildTimelineExportWarnings(
  catalog: RcaDataCatalog,
  timelineItems: CanvasItem[],
): string[] {
  if (catalog.notifications.length === 0) {
    return [
      'Notification timeline was not added: no notifications are in the current investigation evidence (check the Notifications tab on Data Retrieval before exporting).',
    ];
  }
  if (timelineItems.length === 0) {
    return [
      `Notification timeline was not built despite ${catalog.notifications.length} notification(s) in the export catalog.`,
    ];
  }
  return [];
}

export async function populateRcaCanvasFromReport(
  client: CogniteClient,
  project: string,
  canvasId: string,
  input: PopulateRcaCanvasInput,
): Promise<PopulateRcaCanvasResult> {
  const reportProgress = input.onProgress ?? (() => {});

  reportProgress(populateProgressStep('analyzing'));
  const [plan, selectionResult] = await Promise.all([
    generateRcaCanvasLayoutPlan(client, project, {
      rcaText: input.rcaText,
      catalog: input.catalog,
    }),
    selectSupplementaryTimeSeries(client, project, {
      rcaText: input.rcaText,
      catalog: input.catalog,
    }),
  ]);

  reportProgress(populateProgressStep('resolvingLayout'));
  const { slots, warnings: layoutWarnings } = resolveLayoutPlan(
    plan,
    input.catalog,
  );
  const warnings = [...layoutWarnings, ...selectionResult.warnings];

  reportProgress(populateProgressStep('buildingSections'));
  const { items: startingPointItems, sectionHeight: startingPointHeight } =
    buildStartingPointSection(input.catalog, input.startingPoint ?? {}, 0);
  const rcaStartY =
    startingPointHeight > 0 ? startingPointHeight + SECTION_GAP : 0;
  const rcaItems = layoutRcaCanvasSlots(slots, rcaStartY);
  const lastY = maxBottomOfItems([...startingPointItems, ...rcaItems]);
  let nextSectionY = lastY + SECTION_GAP;

  const { items: timelineItems, sectionHeight: timelineHeight } =
    buildNotificationTimelineSection(input.catalog, nextSectionY);
  if (timelineHeight > 0) {
    nextSectionY += timelineHeight + SECTION_GAP;
  }
  const { items: limsItems, sectionHeight: limsHeight } =
    buildLimsResultsSection(input.catalog, nextSectionY);
  if (limsHeight > 0) {
    nextSectionY += limsHeight + SECTION_GAP;
  }
  const primaryCatalog = {
    ...input.catalog,
    timeSeries: selectionResult.timeSeries,
  };
  const { items: primaryItems } = buildPrimaryAssetSection(
    primaryCatalog,
    nextSectionY,
  );
  const placed = [
    ...startingPointItems,
    ...rcaItems,
    ...timelineItems,
    ...limsItems,
    ...primaryItems,
  ];
  warnings.push(...buildTimelineExportWarnings(input.catalog, timelineItems));

  reportProgress(populateProgressStep('writingItems'));
  const { nodesWritten, itemsRequested } = await appendPlacedCanvasItems(
    client,
    DEFAULT_CANVAS_CONFIG,
    canvasId,
    placed,
  );

  if (nodesWritten < itemsRequested) {
    warnings.push(
      `Canvas write skipped ${itemsRequested - nodesWritten} of ${itemsRequested} planned items (invalid or unsupported item shape).`,
    );
  }

  return { itemsPlaced: itemsRequested, nodesWritten, warnings };
}
