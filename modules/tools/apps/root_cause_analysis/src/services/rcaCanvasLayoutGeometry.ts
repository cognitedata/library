/**
 * Position RCA canvas layout slots into absolute x/y coordinates.
 */

import { getCanvasConfig } from "@/canvas-builder/config";
import {
	BOX_ANNOTATION_TYPE,
	DEFAULT_BOX_Z_INDEX,
	DEFAULT_FDM_CARD_Z_INDEX,
	DEFAULT_POLYLINE_Z_INDEX,
	DEFAULT_RCA_STEP_ARROW_STYLE,
	NOTIFICATION_TIMELINE_TITLE_Z_INDEX,
	POLYLINE_ANNOTATION_TYPE,
	RCA_HYPOTHESIS_LABEL_FILL,
	RCA_HYPOTHESIS_LABEL_FONT_SIZE,
	TEXT_ANNOTATION_TYPE,
} from "@/canvas-builder/constants";
import {
	CARD_HEIGHT,
	CARD_WIDTH,
	ROW_GAP,
} from "@/canvas-builder/services/canvas-layout";
import type { CanvasItem } from "@/canvas-builder/types";
import type { RcaCanvasLayoutSlot } from "@/services/rcaCanvasLayoutResolver";
import {
	estimateStickyHeight,
	RCA_SUMMARY_TEXT_WIDTH,
	STICKY_WIDTH,
	textAnnotationItem,
	textAnnotationLayoutHeight,
} from "@/services/rcaCanvasLayoutResolver";
import { CANVAS_ANNOTATION_CONTAINER } from "@/services/rcaCanvasLayoutTypes";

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

export interface ItemRect {
	x: number;
	y: number;
	width: number;
	height: number;
}

export interface Bounds {
	minX: number;
	minY: number;
	maxX: number;
	maxY: number;
}

export interface PlaceCardOptions {
	width?: number;
	height?: number;
	minHeight?: number;
	maxWidth?: number;
	maxHeight?: number;
	zIndex?: number;
	nodeInstanceId?: string;
}

export interface TitledCardRowOptions {
	title: string;
	startY: number;
	gap: number;
	headerBandHeight?: number;
	minRowHeight?: number;
	cards: Array<{ item: CanvasItem; opts?: PlaceCardOptions }>;
	connectArrows?: boolean;
}

export function itemRect(item: CanvasItem): ItemRect | null {
	if (item.type === CANVAS_ANNOTATION_CONTAINER) {
		if (item.annotationType === POLYLINE_ANNOTATION_TYPE) return null;
		const props = item.properties ?? {};
		const x = typeof props.x === "number" ? props.x : 0;
		const y = typeof props.y === "number" ? props.y : (item.y ?? 0);
		if (item.annotationType === TEXT_ANNOTATION_TYPE) {
			return {
				x,
				y,
				width: RCA_SUMMARY_TEXT_WIDTH,
				height: textAnnotationLayoutHeight(item),
			};
		}
		const width = typeof props.width === "number" ? props.width : CARD_WIDTH;
		const height = typeof props.height === "number" ? props.height : 0;
		return { x, y, width, height };
	}
	return {
		x: item.x ?? 0,
		y: item.y ?? 0,
		width: item.width ?? CARD_WIDTH,
		height: item.height ?? CARD_HEIGHT,
	};
}

export function boundsOfItems(items: CanvasItem[]): Bounds {
	const bounds: Bounds = {
		minX: Number.POSITIVE_INFINITY,
		minY: Number.POSITIVE_INFINITY,
		maxX: Number.NEGATIVE_INFINITY,
		maxY: Number.NEGATIVE_INFINITY,
	};
	for (const item of items) {
		if (
			item.type === CANVAS_ANNOTATION_CONTAINER &&
			item.annotationType === BOX_ANNOTATION_TYPE
		) {
			continue;
		}
		const rect = itemRect(item);
		if (!rect) continue;
		bounds.minX = Math.min(bounds.minX, rect.x);
		bounds.minY = Math.min(bounds.minY, rect.y);
		bounds.maxX = Math.max(bounds.maxX, rect.x + rect.width);
		bounds.maxY = Math.max(bounds.maxY, rect.y + rect.height);
	}
	return bounds;
}

export function createBoxAnnotation(
	x: number,
	y: number,
	width: number,
	height: number
): CanvasItem {
	return {
		type: CANVAS_ANNOTATION_CONTAINER,
		containerId: getCanvasConfig().canvasAnnotationContainerId,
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

export function placeCard(
	item: CanvasItem,
	x: number,
	y: number,
	opts?: PlaceCardOptions
): CanvasItem {
	if (item.type === CANVAS_ANNOTATION_CONTAINER) {
		const props = item.properties ?? {};
		const width =
			opts?.width ??
			(typeof props.width === "number" ? props.width : STICKY_WIDTH);
		const rawHeight =
			opts?.height ??
			(typeof props.height === "number"
				? props.height
				: estimateStickyHeight(String(props.text ?? "")));
		const height =
			opts?.minHeight !== undefined
				? Math.max(rawHeight, opts.minHeight)
				: rawHeight;
		return {
			...item,
			...(opts?.nodeInstanceId ? { nodeInstanceId: opts.nodeInstanceId } : {}),
			properties: {
				...props,
				x,
				y,
				width,
				height,
				...(opts?.zIndex !== undefined ? { zIndex: opts.zIndex } : {}),
			},
		};
	}

	const existingProps = item.properties ?? {};
	const zIndex =
		opts?.zIndex ??
		(typeof existingProps.zIndex === "number"
			? existingProps.zIndex
			: DEFAULT_FDM_CARD_Z_INDEX);

	return {
		...item,
		x,
		y,
		width: opts?.width ?? item.width ?? CARD_WIDTH,
		height: opts?.height ?? item.height ?? CARD_HEIGHT,
		maxWidth: opts?.maxWidth ?? item.maxWidth ?? 600,
		maxHeight: opts?.maxHeight ?? item.maxHeight ?? 600,
		...(opts?.nodeInstanceId ? { nodeInstanceId: opts.nodeInstanceId } : {}),
		properties: { ...existingProps, zIndex },
	};
}

export function placeAnnotation(
	item: CanvasItem,
	x: number,
	y: number,
	width: number,
	height: number
): CanvasItem {
	return placeCard(item, x, y, { width, height });
}

export function placeTextLabel(
	item: CanvasItem,
	x: number,
	y: number
): CanvasItem {
	return {
		...item,
		properties: {
			...(item.properties ?? {}),
			x,
			y,
		},
	};
}

export function titledCardRow(options: TitledCardRowOptions): {
	items: CanvasItem[];
	sectionHeight: number;
} {
	const items: CanvasItem[] = [];
	const titleItem = textAnnotationItem(
		options.title,
		{},
		{
			fontSize: RCA_HYPOTHESIS_LABEL_FONT_SIZE,
			fill: RCA_HYPOTHESIS_LABEL_FILL,
			zIndex: NOTIFICATION_TIMELINE_TITLE_Z_INDEX,
		}
	);
	const headerHeight =
		options.headerBandHeight ?? textAnnotationLayoutHeight(titleItem);
	const cardsY = options.startY + headerHeight + options.gap;

	items.push(placeTextLabel(titleItem, 0, options.startY));

	let colX = 0;
	let rowHeight = options.minRowHeight ?? 0;
	const nodeInstanceIds: string[] = [];

	for (const card of options.cards) {
		const nodeInstanceId = options.connectArrows
			? (card.opts?.nodeInstanceId ?? crypto.randomUUID())
			: card.opts?.nodeInstanceId;
		if (nodeInstanceId) {
			nodeInstanceIds.push(nodeInstanceId);
		}
		const placed = placeCard(card.item, colX, cardsY, {
			...card.opts,
			...(nodeInstanceId ? { nodeInstanceId } : {}),
		});
		items.push(placed);
		const rect = itemRect(placed);
		if (rect) {
			colX += rect.width + STEP_DATA_GAP;
			rowHeight = Math.max(rowHeight, rect.height);
		}
	}

	if (options.connectArrows) {
		for (let i = 0; i < nodeInstanceIds.length - 1; i++) {
			items.push(
				createStepFlowArrow(nodeInstanceIds[i], nodeInstanceIds[i + 1])
			);
		}
	}

	return {
		items,
		sectionHeight: headerHeight + options.gap + rowHeight,
	};
}

function itemBottom(item: CanvasItem): number {
	const rect = itemRect(item);
	return rect ? rect.y + rect.height : 0;
}

export function maxBottomOfItems(items: CanvasItem[]): number {
	if (items.length === 0) return 0;
	return Math.max(...items.map(itemBottom));
}

interface StepStickyPlacement {
	stepIndex: number;
	nodeInstanceId: string;
}

export function createStepFlowArrow(fromId: string, toId: string): CanvasItem {
	return {
		type: CANVAS_ANNOTATION_CONTAINER,
		containerId: getCanvasConfig().canvasAnnotationContainerId,
		annotationType: POLYLINE_ANNOTATION_TYPE,
		properties: {
			fromId,
			toId,
			anchorStartTo: "right",
			anchorEndTo: "left",
			vertices: [{ x: 0, y: 0 }],
			startEndType: "none",
			endEndType: "arrow",
			style: { ...DEFAULT_RCA_STEP_ARROW_STYLE },
			zIndex: DEFAULT_POLYLINE_Z_INDEX,
		},
	};
}

export function layoutRcaCanvasSlots(
	slots: RcaCanvasLayoutSlot[],
	startY = 0
): CanvasItem[] {
	const placed: CanvasItem[] = [];
	const rowIndices = [...new Set(slots.map((s) => s.rowIndex))].sort(
		(a, b) => a - b
	);

	let rowY = startY;

	for (const rowIndex of rowIndices) {
		const rowSlots = slots.filter((s) => s.rowIndex === rowIndex);
		const hypothesisLabel = rowSlots.find(
			(s) => s.kind === "rcaHypothesisLabel"
		);
		const header = rowSlots.find((s) => s.kind === "rcaHeader");
		const stepIndices = [
			...new Set(
				rowSlots
					.filter((s) => s.stepIndex !== undefined)
					.map((s) => s.stepIndex as number)
			),
		].sort((a, b) => a - b);

		let hypothesisBandHeight = 0;
		if (hypothesisLabel) {
			placed.push(placeTextLabel(hypothesisLabel.item, 0, rowY));
			hypothesisBandHeight =
				textAnnotationLayoutHeight(hypothesisLabel.item) + HYPOTHESIS_LABEL_GAP;
		}

		const boxY = rowY + hypothesisBandHeight;
		const contentOriginX = BOX_PADDING;
		const contentY = boxY + BOX_PADDING;
		const rowContentItems: CanvasItem[] = [];
		const rowArrows: CanvasItem[] = [];

		let headerHeight = 0;
		if (header) {
			const placedHeader = placeTextLabel(
				header.item,
				contentOriginX,
				contentY
			);
			rowContentItems.push(placedHeader);
			headerHeight = textAnnotationLayoutHeight(header.item);
		}

		const stepsY = contentY + headerHeight + (header ? ROW_HEADER_GAP : 0);
		let maxStepColumnHeight = 0;
		const stepStickyPlacements: StepStickyPlacement[] = [];

		for (const stepIndex of stepIndices) {
			const stepItemsStart = rowContentItems.length;
			const stepX = contentOriginX + stepIndex * (STEP_WIDTH + STEP_GAP);
			const sticky = rowSlots.find(
				(s) => s.kind === "stepSticky" && s.stepIndex === stepIndex
			);
			const dataSlots = rowSlots.filter(
				(s) => s.kind === "stepData" && s.stepIndex === stepIndex
			);
			const missingDataSlots = rowSlots.filter(
				(s) => s.kind === "stepMissingData" && s.stepIndex === stepIndex
			);

			let stickyHeight = 0;
			if (sticky) {
				const nodeInstanceId = crypto.randomUUID();
				const placedSticky = placeCard(sticky.item, stepX, stepsY, {
					nodeInstanceId,
				});
				rowContentItems.push(placedSticky);
				stepStickyPlacements.push({ stepIndex, nodeInstanceId });
				stickyHeight = itemRect(placedSticky)?.height ?? 0;
			}

			const dataStartY = stepsY + stickyHeight + (sticky ? STEP_STICKY_GAP : 0);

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
				const placedItem = placeCard(dataSlot.item, x, y);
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
				const placedMissing = placeCard(missingSlot.item, stepX, missingY);
				rowContentItems.push(placedMissing);
				missingY = itemBottom(placedMissing) + STEP_STICKY_GAP;
			}

			const stepItems = rowContentItems.slice(stepItemsStart);
			if (stepItems.length > 0) {
				maxStepColumnHeight = Math.max(
					maxStepColumnHeight,
					maxBottomOfItems(stepItems) - stepsY
				);
			}
		}

		for (let i = 0; i < stepStickyPlacements.length - 1; i++) {
			const from = stepStickyPlacements[i];
			const to = stepStickyPlacements[i + 1];
			if (to.stepIndex === from.stepIndex + 1) {
				rowArrows.push(
					createStepFlowArrow(from.nodeInstanceId, to.nodeInstanceId)
				);
			}
		}

		const contentHeight =
			headerHeight + (header ? ROW_HEADER_GAP : 0) + maxStepColumnHeight;

		if (rowContentItems.length > 0) {
			const bounds = boundsOfItems(rowContentItems);
			const boxWidth = bounds.maxX - bounds.minX + 2 * BOX_PADDING;
			const boxHeight = bounds.maxY - bounds.minY + 2 * BOX_PADDING;
			// Box first (same order as floc boxes) so it sits behind content.
			placed.push(
				createBoxAnnotation(0, boxY, boxWidth, boxHeight),
				...rowContentItems,
				...rowArrows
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
