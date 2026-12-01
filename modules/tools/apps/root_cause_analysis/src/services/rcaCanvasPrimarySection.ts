/**
 * Build and position the primary-asset section below RCA rows.
 */

import {
  FILE_VIEW,
  INCIDENT_VIEW,
  TIMESERIES_VIEW,
} from '@/services/cdfViews';
import { groupFilesByCategoryForFloc } from '@/services/rcaCanvasFileCategoryLayout';
import {
  BOX_PADDING,
  STEP_DATA_GAP,
} from '@/services/rcaCanvasLayoutGeometry';
import {
  buildCatalogAssetCanvasItem,
  createCanvasCatalogIndex,
  stickyNoteItem,
} from '@/services/rcaCanvasLayoutResolver';
import {
  type CatalogInstanceRef,
  type FlocResourcePartition,
  type RcaDataCatalog,
  catalogInstanceKey,
  collectFlocFiles,
  collectFlocTimeSeries,
  getAllFlocsInCatalog,
  getDirectEquipmentForFloc,
  partitionIncidentsAcrossFlocs,
  partitionResourcesAcrossFlocs,
  sortFlocsByPathDistance,
} from '@/services/rcaDataCatalog';
import type { AgentAssetsAndEquipmentRef } from '@/services/relatedAssets';
import { DEFAULT_CANVAS_CONFIG } from '@/work_package_backend/config';
import {
  BOX_ANNOTATION_TYPE,
  DEFAULT_BOX_Z_INDEX,
  DEFAULT_FDM_CARD_Z_INDEX,
  defaultFdmCardProperties,
} from '@/work_package_backend/constants';
import {
  CARD_HEIGHT,
  CARD_WIDTH,
  ROW_GAP,
} from '@/work_package_backend/services/canvas-layout';
import type { CanvasItem } from '@/work_package_backend/types';

export interface PrimaryAssetSectionResult {
  items: CanvasItem[];
  sectionHeight: number;
}

export { BOX_PADDING };
export const FLOC_BOX_GAP = 80;
export const RESOURCE_COLUMN_GAP = 80;
export const CATEGORY_STICKY_WIDTH = 240;

interface Bounds {
  minX: number;
  minY: number;
  maxX: number;
  maxY: number;
}

interface LayoutRowResult {
  items: CanvasItem[];
  rowHeight: number;
  rowWidth: number;
}

function emptyBounds(): Bounds {
  return {
    minX: Number.POSITIVE_INFINITY,
    minY: Number.POSITIVE_INFINITY,
    maxX: Number.NEGATIVE_INFINITY,
    maxY: Number.NEGATIVE_INFINITY,
  };
}

function includeBounds(bounds: Bounds, x: number, y: number, w: number, h: number): void {
  bounds.minX = Math.min(bounds.minX, x);
  bounds.minY = Math.min(bounds.minY, y);
  bounds.maxX = Math.max(bounds.maxX, x + w);
  bounds.maxY = Math.max(bounds.maxY, y + h);
}

function placeFdmItem(item: CanvasItem, x: number, y: number): CanvasItem {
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
    height: CARD_HEIGHT,
    maxWidth: item.maxWidth ?? 600,
    maxHeight: item.maxHeight ?? 600,
    properties: { ...existingProps, zIndex },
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

function stickyDimensions(item: CanvasItem): { width: number; height: number } {
  const props = item.properties ?? {};
  const width =
    typeof props.width === 'number' ? props.width : CATEGORY_STICKY_WIDTH;
  const height =
    typeof props.height === 'number' ? props.height : CARD_HEIGHT;
  return { width, height };
}

function buildFileCanvasItem(resource: CatalogInstanceRef): CanvasItem {
  const config = DEFAULT_CANVAS_CONFIG;
  const view = FILE_VIEW;
  return {
    type: 'fdmInstance',
    containerId: config.canvasInstanceContainerId,
    instanceExternalId: resource.externalId,
    instanceSpace: resource.space,
    viewExternalId: view.externalId,
    viewSpace: view.space,
    viewVersion: view.version,
    label: resource.name ?? resource.externalId,
    properties: defaultFdmCardProperties(),
  };
}

function buildTimeSeriesCanvasItem(resource: CatalogInstanceRef): CanvasItem {
  const config = DEFAULT_CANVAS_CONFIG;
  const view = TIMESERIES_VIEW;
  return {
    type: 'fdmInstance',
    containerId: config.canvasInstanceContainerId,
    instanceExternalId: resource.externalId,
    instanceSpace: resource.space,
    viewExternalId: view.externalId,
    viewSpace: view.space,
    viewVersion: view.version,
    label: resource.name ?? resource.externalId,
    properties: defaultFdmCardProperties(),
  };
}

function buildIncidentCanvasItem(
  resource: CatalogInstanceRef,
): CanvasItem {
  const config = DEFAULT_CANVAS_CONFIG;
  const view = INCIDENT_VIEW;
  return {
    type: 'fdmInstance',
    containerId: config.canvasInstanceContainerId,
    instanceExternalId: resource.externalId,
    instanceSpace: resource.space,
    viewExternalId: view.externalId,
    viewSpace: view.space,
    viewVersion: view.version,
    label: resource.name ?? resource.externalId,
    properties: defaultFdmCardProperties(),
  };
}

function createFlocBoxAnnotation(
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

function flocAsCatalogRef(
  floc: AgentAssetsAndEquipmentRef,
): CatalogInstanceRef {
  return {
    space: floc.space,
    externalId: floc.externalId,
    ...(floc.name ? { name: floc.name } : {}),
    ...(floc.path ? { path: floc.path } : {}),
  };
}

function placeResourceRow(
  buildItem: (ref: CatalogInstanceRef) => CanvasItem,
  resources: CatalogInstanceRef[],
  startX: number,
  startY: number,
): LayoutRowResult {
  if (resources.length === 0) {
    return { items: [], rowHeight: 0, rowWidth: 0 };
  }

  const items: CanvasItem[] = [];
  let colX = startX;
  for (const resource of resources) {
    const placed = placeFdmItem(buildItem(resource), colX, startY);
    items.push(placed);
    colX += CARD_WIDTH + STEP_DATA_GAP;
  }

  const rowWidth = colX - startX - STEP_DATA_GAP;
  return { items, rowHeight: CARD_HEIGHT, rowWidth };
}

function placeCategoryRow(
  label: string,
  files: CatalogInstanceRef[],
  startX: number,
  startY: number,
): LayoutRowResult {
  if (files.length === 0) {
    return { items: [], rowHeight: 0, rowWidth: 0 };
  }

  const sticky = stickyNoteItem(label, CATEGORY_STICKY_WIDTH);
  const { width: stickyWidth, height: stickyHeight } = stickyDimensions(sticky);
  const stickyHeightAligned = Math.max(stickyHeight, CARD_HEIGHT);
  const placedSticky = placeStickyItem(
    sticky,
    startX,
    startY,
    stickyWidth,
    stickyHeightAligned,
  );

  const fileStartX = startX + stickyWidth + STEP_DATA_GAP;
  const { items: fileItems, rowWidth: filesWidth } = placeResourceRow(
    buildFileCanvasItem,
    files,
    fileStartX,
    startY,
  );

  const rowWidth = stickyWidth + (files.length > 0 ? STEP_DATA_GAP + filesWidth : 0);
  const rowHeight = Math.max(stickyHeightAligned, CARD_HEIGHT);

  return {
    items: [placedSticky, ...fileItems],
    rowHeight,
    rowWidth,
  };
}

function layoutAssetHierarchy(
  catalog: RcaDataCatalog,
  index: ReturnType<typeof createCanvasCatalogIndex>,
  floc: AgentAssetsAndEquipmentRef,
  partition: FlocResourcePartition,
  boxX: number,
  boxY: number,
): { items: CanvasItem[]; hierarchyMaxRight: number } {
  const items: CanvasItem[] = [];
  const flocRef = flocAsCatalogRef(floc);
  const contentX = boxX + BOX_PADDING;
  let rowY = boxY + BOX_PADDING;
  let hierarchyMaxRight = contentX;

  const flocItem = placeFdmItem(
    buildCatalogAssetCanvasItem(
      floc.space,
      floc.externalId,
      catalog,
      index,
      floc.name,
    ),
    contentX,
    rowY,
  );
  items.push(flocItem);
  hierarchyMaxRight = Math.max(hierarchyMaxRight, contentX + CARD_WIDTH);

  let colX = contentX + CARD_WIDTH + STEP_DATA_GAP;
  for (const equipment of getDirectEquipmentForFloc(catalog, flocRef)) {
    const equipItem = placeFdmItem(
      buildCatalogAssetCanvasItem(
        equipment.space,
        equipment.externalId,
        catalog,
        index,
        equipment.name,
      ),
      colX,
      rowY,
    );
    items.push(equipItem);
    hierarchyMaxRight = Math.max(hierarchyMaxRight, colX + CARD_WIDTH);
    colX += CARD_WIDTH + STEP_DATA_GAP;
  }

  rowY += CARD_HEIGHT + ROW_GAP;

  for (const row of partition.equipmentRows) {
    const tagItem = placeFdmItem(
      buildCatalogAssetCanvasItem(
        row.pair.tag.space,
        row.pair.tag.externalId,
        catalog,
        index,
        row.pair.tag.name,
      ),
      contentX,
      rowY,
    );
    items.push(tagItem);
    hierarchyMaxRight = Math.max(hierarchyMaxRight, contentX + CARD_WIDTH);

    const equipX = contentX + CARD_WIDTH + STEP_DATA_GAP;
    const equipItem = placeFdmItem(
      buildCatalogAssetCanvasItem(
        row.pair.equipment.space,
        row.pair.equipment.externalId,
        catalog,
        index,
        row.pair.equipment.name,
      ),
      equipX,
      rowY,
    );
    items.push(equipItem);
    hierarchyMaxRight = Math.max(hierarchyMaxRight, equipX + CARD_WIDTH);

    rowY += CARD_HEIGHT + ROW_GAP;
  }

  return { items, hierarchyMaxRight };
}

function layoutResourceColumn(
  catalog: RcaDataCatalog,
  partition: FlocResourcePartition,
  incidents: CatalogInstanceRef[],
  startX: number,
  startY: number,
): { items: CanvasItem[]; columnBottomY: number; columnMaxRight: number } {
  const items: CanvasItem[] = [];
  let rowY = startY;
  let columnMaxRight = startX;

  const timeSeries = collectFlocTimeSeries(partition, catalog);
  const tsRow = placeResourceRow(
    buildTimeSeriesCanvasItem,
    timeSeries,
    startX,
    rowY,
  );
  if (tsRow.items.length > 0) {
    items.push(...tsRow.items);
    columnMaxRight = Math.max(columnMaxRight, startX + tsRow.rowWidth);
    rowY += tsRow.rowHeight + ROW_GAP;
  }

  const flocFiles = collectFlocFiles(partition, catalog);
  const { incidentCategoryFiles, incidentAttachmentCategoryFiles, categoryRows } =
    groupFilesByCategoryForFloc(flocFiles);

  const incidentRowItems: CatalogInstanceRef[] = [
    ...incidents,
    ...incidentCategoryFiles,
    ...incidentAttachmentCategoryFiles,
  ];
  incidentRowItems.sort((a, b) => a.externalId.localeCompare(b.externalId));

  let incidentColX = startX;
  const incidentCards: CanvasItem[] = [];
  for (const ref of incidentRowItems) {
    const item =
      incidents.some(
        (i) =>
          i.space === ref.space && i.externalId === ref.externalId,
      )
        ? buildIncidentCanvasItem(ref)
        : buildFileCanvasItem(ref);
    incidentCards.push(placeFdmItem(item, incidentColX, rowY));
    incidentColX += CARD_WIDTH + STEP_DATA_GAP;
  }

  if (incidentCards.length > 0) {
    items.push(...incidentCards);
    columnMaxRight = Math.max(
      columnMaxRight,
      incidentColX - STEP_DATA_GAP,
    );
    rowY += CARD_HEIGHT + ROW_GAP;
  }

  for (const categoryRow of categoryRows) {
    const placed = placeCategoryRow(
      categoryRow.label,
      categoryRow.files,
      startX,
      rowY,
    );
    if (placed.items.length === 0) continue;
    items.push(...placed.items);
    columnMaxRight = Math.max(columnMaxRight, startX + placed.rowWidth);
    rowY += placed.rowHeight + ROW_GAP;
  }

  const columnBottomY = items.length > 0 ? rowY - ROW_GAP : startY;

  return { items, columnBottomY, columnMaxRight };
}

function layoutFlocBox(
  catalog: RcaDataCatalog,
  index: ReturnType<typeof createCanvasCatalogIndex>,
  floc: AgentAssetsAndEquipmentRef,
  partition: FlocResourcePartition,
  incidents: CatalogInstanceRef[],
  boxX: number,
  boxY: number,
): { items: CanvasItem[]; boxHeight: number } {
  const bounds = emptyBounds();
  const {
    items: hierarchyItems,
    hierarchyMaxRight,
  } = layoutAssetHierarchy(catalog, index, floc, partition, boxX, boxY);

  const resourceStartX = hierarchyMaxRight + RESOURCE_COLUMN_GAP;
  const resourceStartY = boxY + BOX_PADDING;

  const { items: resourceItems } = layoutResourceColumn(
    catalog,
    partition,
    incidents,
    resourceStartX,
    resourceStartY,
  );

  const items = [...hierarchyItems, ...resourceItems];

  for (const item of items) {
    if (item.type === 'CanvasAnnotation') {
      const props = item.properties ?? {};
      const x = typeof props.x === 'number' ? props.x : 0;
      const y = typeof props.y === 'number' ? props.y : item.y ?? 0;
      const w = typeof props.width === 'number' ? props.width : CARD_WIDTH;
      const h = typeof props.height === 'number' ? props.height : CARD_HEIGHT;
      includeBounds(bounds, x, y, w, h);
    } else {
      includeBounds(
        bounds,
        item.x ?? 0,
        item.y ?? 0,
        item.width ?? CARD_WIDTH,
        item.height ?? CARD_HEIGHT,
      );
    }
  }

  if (!Number.isFinite(bounds.minX)) {
    const box = createFlocBoxAnnotation(
      boxX,
      boxY,
      CARD_WIDTH + 2 * BOX_PADDING,
      CARD_HEIGHT + 2 * BOX_PADDING,
    );
    return { items: [box, ...items], boxHeight: CARD_HEIGHT + 2 * BOX_PADDING };
  }

  const boxWidth = bounds.maxX - bounds.minX + 2 * BOX_PADDING;
  const boxHeight = bounds.maxY - bounds.minY + 2 * BOX_PADDING;
  const box = createFlocBoxAnnotation(boxX, boxY, boxWidth, boxHeight);

  return { items: [box, ...items], boxHeight };
}

export function buildPrimaryAssetSection(
  catalog: RcaDataCatalog,
  startY: number,
): PrimaryAssetSectionResult {
  const index = createCanvasCatalogIndex(catalog);
  const partitions = partitionResourcesAcrossFlocs(catalog);
  const incidentPartitions = partitionIncidentsAcrossFlocs(catalog);
  const sortedFlocs = sortFlocsByPathDistance(
    catalog,
    getAllFlocsInCatalog(catalog),
  );

  const items: CanvasItem[] = [];
  let boxY = startY;

  for (const floc of sortedFlocs) {
    const flocKey = catalogInstanceKey(floc.space, floc.externalId);
    const partition = partitions.get(flocKey) ?? {
      flocRow: [],
      equipmentRows: [],
    };
    const incidents = incidentPartitions.get(flocKey) ?? [];

    const { items: boxItems, boxHeight } = layoutFlocBox(
      catalog,
      index,
      floc,
      partition,
      incidents,
      0,
      boxY,
    );
    items.push(...boxItems);
    boxY += boxHeight + FLOC_BOX_GAP;
  }

  const sectionHeight = boxY - startY - (sortedFlocs.length > 0 ? FLOC_BOX_GAP : 0);

  return { items, sectionHeight };
}
