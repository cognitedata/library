/**
 * Build and position the primary-asset section below RCA rows.
 */

import { DEFAULT_FDM_CARD_Z_INDEX } from "@/canvas-builder/constants";
import {
	CARD_HEIGHT,
	CARD_WIDTH,
	ROW_GAP,
} from "@/canvas-builder/services/canvas-layout";
import type { CanvasItem } from "@/canvas-builder/types";
import { getFileView, getTimeSeriesView } from "@/services/cdfViews";
import { groupFilesByCategoryForFloc } from "@/services/rcaCanvasFileCategoryLayout";
import {
	BOX_PADDING,
	createBoxAnnotation,
	emptyBounds,
	includeBounds,
	placeStickyItem,
	STEP_DATA_GAP,
} from "@/services/rcaCanvasLayoutGeometry";
import {
	buildCatalogAssetCanvasItem,
	createCanvasCatalogIndex,
	stickyNoteItem,
} from "@/services/rcaCanvasLayoutResolver";
import {
	CANVAS_ANNOTATION_CONTAINER,
	fdmInstanceItem,
} from "@/services/rcaCanvasLayoutTypes";
import {
	type CatalogInstanceRef,
	catalogInstanceKey,
	collectFlocFiles,
	collectFlocTimeSeries,
	type FlocResourcePartition,
	getAllFlocsInCatalog,
	getDirectEquipmentForFloc,
	partitionResourcesAcrossFlocs,
	type RcaDataCatalog,
	sortFlocsByPathDistance,
} from "@/services/rcaDataCatalog";
import type { AgentAssetsAndEquipmentRef } from "@/services/relatedAssets";

export interface PrimaryAssetSectionResult {
	items: CanvasItem[];
	sectionHeight: number;
}

const FLOC_BOX_GAP = 80;
const RESOURCE_COLUMN_GAP = 80;
const CATEGORY_STICKY_WIDTH = 240;

interface LayoutRowResult {
	items: CanvasItem[];
	rowHeight: number;
	rowWidth: number;
}

function placeFdmItem(item: CanvasItem, x: number, y: number): CanvasItem {
	const existingProps = item.properties ?? {};
	const zIndex =
		typeof existingProps.zIndex === "number"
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

function stickyDimensions(item: CanvasItem): { width: number; height: number } {
	const props = item.properties ?? {};
	const width =
		typeof props.width === "number" ? props.width : CATEGORY_STICKY_WIDTH;
	const height = typeof props.height === "number" ? props.height : CARD_HEIGHT;
	return { width, height };
}

function buildFileCanvasItem(resource: CatalogInstanceRef): CanvasItem {
	return fdmInstanceItem(
		getFileView(),
		resource,
		resource.name ?? resource.externalId
	);
}

function buildTimeSeriesCanvasItem(resource: CatalogInstanceRef): CanvasItem {
	return fdmInstanceItem(
		getTimeSeriesView(),
		resource,
		resource.name ?? resource.externalId
	);
}

function flocAsCatalogRef(
	floc: AgentAssetsAndEquipmentRef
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
	startY: number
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
	startY: number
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
		stickyHeightAligned
	);

	const fileStartX = startX + stickyWidth + STEP_DATA_GAP;
	const { items: fileItems, rowWidth: filesWidth } = placeResourceRow(
		buildFileCanvasItem,
		files,
		fileStartX,
		startY
	);

	const rowWidth =
		stickyWidth + (files.length > 0 ? STEP_DATA_GAP + filesWidth : 0);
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
	boxX: number,
	boxY: number
): { items: CanvasItem[]; hierarchyMaxRight: number } {
	const items: CanvasItem[] = [];
	const flocRef = flocAsCatalogRef(floc);
	const contentX = boxX + BOX_PADDING;
	const rowY = boxY + BOX_PADDING;
	let hierarchyMaxRight = contentX;

	const flocItem = placeFdmItem(
		buildCatalogAssetCanvasItem(
			floc.space,
			floc.externalId,
			catalog,
			index,
			floc.name
		),
		contentX,
		rowY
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
				equipment.name
			),
			colX,
			rowY
		);
		items.push(equipItem);
		hierarchyMaxRight = Math.max(hierarchyMaxRight, colX + CARD_WIDTH);
		colX += CARD_WIDTH + STEP_DATA_GAP;
	}

	return { items, hierarchyMaxRight };
}

function layoutResourceColumn(
	catalog: RcaDataCatalog,
	partition: FlocResourcePartition,
	startX: number,
	startY: number
): { items: CanvasItem[]; columnBottomY: number; columnMaxRight: number } {
	const items: CanvasItem[] = [];
	let rowY = startY;
	let columnMaxRight = startX;

	const timeSeries = collectFlocTimeSeries(partition, catalog);
	const tsRow = placeResourceRow(
		buildTimeSeriesCanvasItem,
		timeSeries,
		startX,
		rowY
	);
	if (tsRow.items.length > 0) {
		items.push(...tsRow.items);
		columnMaxRight = Math.max(columnMaxRight, startX + tsRow.rowWidth);
		rowY += tsRow.rowHeight + ROW_GAP;
	}

	const flocFiles = collectFlocFiles(partition, catalog);
	const { categoryRows } = groupFilesByCategoryForFloc(flocFiles);

	for (const categoryRow of categoryRows) {
		const placed = placeCategoryRow(
			categoryRow.label,
			categoryRow.files,
			startX,
			rowY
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
	boxX: number,
	boxY: number
): { items: CanvasItem[]; boxHeight: number } {
	const bounds = emptyBounds();
	const { items: hierarchyItems, hierarchyMaxRight } = layoutAssetHierarchy(
		catalog,
		index,
		floc,
		boxX,
		boxY
	);

	const resourceStartX = hierarchyMaxRight + RESOURCE_COLUMN_GAP;
	const resourceStartY = boxY + BOX_PADDING;

	const { items: resourceItems } = layoutResourceColumn(
		catalog,
		partition,
		resourceStartX,
		resourceStartY
	);

	const items = [...hierarchyItems, ...resourceItems];

	for (const item of items) {
		if (item.type === CANVAS_ANNOTATION_CONTAINER) {
			const props = item.properties ?? {};
			const x = typeof props.x === "number" ? props.x : 0;
			const y = typeof props.y === "number" ? props.y : (item.y ?? 0);
			const w = typeof props.width === "number" ? props.width : CARD_WIDTH;
			const h = typeof props.height === "number" ? props.height : CARD_HEIGHT;
			includeBounds(bounds, x, y, w, h);
		} else {
			includeBounds(
				bounds,
				item.x ?? 0,
				item.y ?? 0,
				item.width ?? CARD_WIDTH,
				item.height ?? CARD_HEIGHT
			);
		}
	}

	if (!Number.isFinite(bounds.minX)) {
		const box = createBoxAnnotation(
			boxX,
			boxY,
			CARD_WIDTH + 2 * BOX_PADDING,
			CARD_HEIGHT + 2 * BOX_PADDING
		);
		return { items: [box, ...items], boxHeight: CARD_HEIGHT + 2 * BOX_PADDING };
	}

	const boxWidth = bounds.maxX - bounds.minX + 2 * BOX_PADDING;
	const boxHeight = bounds.maxY - bounds.minY + 2 * BOX_PADDING;
	const box = createBoxAnnotation(boxX, boxY, boxWidth, boxHeight);

	return { items: [box, ...items], boxHeight };
}

export function buildPrimaryAssetSection(
	catalog: RcaDataCatalog,
	startY: number
): PrimaryAssetSectionResult {
	const index = createCanvasCatalogIndex(catalog);
	const partitions = partitionResourcesAcrossFlocs(catalog);
	const sortedFlocs = sortFlocsByPathDistance(
		catalog,
		getAllFlocsInCatalog(catalog)
	);

	const items: CanvasItem[] = [];
	let boxY = startY;

	for (const floc of sortedFlocs) {
		const flocKey = catalogInstanceKey(floc.space, floc.externalId);
		const partition = partitions.get(flocKey) ?? {
			flocRow: [],
		};

		const { items: boxItems, boxHeight } = layoutFlocBox(
			catalog,
			index,
			floc,
			partition,
			0,
			boxY
		);
		items.push(...boxItems);
		boxY += boxHeight + FLOC_BOX_GAP;
	}

	const sectionHeight =
		boxY - startY - (sortedFlocs.length > 0 ? FLOC_BOX_GAP : 0);

	return { items, sectionHeight };
}
