/**
 * Build and position the primary-asset section below RCA rows.
 */

import {
	CARD_HEIGHT,
	CARD_WIDTH,
	ROW_GAP,
} from "@/canvas-builder/services/canvas-layout";
import type { CanvasItem } from "@/canvas-builder/types";
import { getInstanceKindView } from "@/services/cdfViews";
import { groupFilesByCategoryForFloc } from "@/services/rcaCanvasFileCategoryLayout";
import {
	BOX_PADDING,
	boundsOfItems,
	createBoxAnnotation,
	itemRect,
	placeCard,
	STEP_DATA_GAP,
} from "@/services/rcaCanvasLayoutGeometry";
import {
	buildCatalogAssetCanvasItem,
	createCanvasCatalogIndex,
	stickyNoteItem,
} from "@/services/rcaCanvasLayoutResolver";
import { fdmInstanceItem } from "@/services/rcaCanvasLayoutTypes";
import {
	type CatalogInstanceRef,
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
import { instanceKey } from "@/utils/cdfDirectRef";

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

function buildFileCanvasItem(resource: CatalogInstanceRef): CanvasItem {
	return fdmInstanceItem(
		getInstanceKindView("file"),
		resource,
		resource.name ?? resource.externalId
	);
}

function buildTimeSeriesCanvasItem(resource: CatalogInstanceRef): CanvasItem {
	return fdmInstanceItem(
		getInstanceKindView("timeSeries"),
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
		const placed = placeCard(buildItem(resource), colX, startY);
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
	const placedSticky = placeCard(sticky, startX, startY, {
		width: CATEGORY_STICKY_WIDTH,
		minHeight: CARD_HEIGHT,
	});
	const stickyRect = itemRect(placedSticky);
	const stickyWidth = stickyRect?.width ?? CATEGORY_STICKY_WIDTH;
	const stickyHeightAligned = stickyRect?.height ?? CARD_HEIGHT;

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

	const flocItem = placeCard(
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
		const equipItem = placeCard(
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
	const bounds = boundsOfItems(items);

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
		const flocKey = instanceKey(floc);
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
