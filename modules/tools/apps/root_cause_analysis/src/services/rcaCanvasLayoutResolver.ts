/**
 * Resolve LLM layout plans into semantic canvas layout slots with catalog validation.
 */

import { getCanvasConfig } from "@/canvas-builder/config";
import {
	DEFAULT_TEXT_FILL,
	DEFAULT_TEXT_FONT_SIZE,
	RCA_HYPOTHESIS_LABEL_FILL,
	RCA_HYPOTHESIS_LABEL_FONT_SIZE,
	RCA_HYPOTHESIS_LABEL_Z_INDEX,
	RCA_SUMMARY_FONT_SIZE,
	RCA_SUMMARY_Z_INDEX,
	STICKY_NOTE_ANNOTATION_TYPE,
	TEXT_ANNOTATION_TYPE,
} from "@/canvas-builder/constants";
import {
	CARD_WIDTH,
	WORK_ORDER_CARD_HEIGHT,
} from "@/canvas-builder/services/canvas-layout";
import type { CanvasItem } from "@/canvas-builder/types";
import {
	getEquipmentView,
	getFileView,
	getTimeSeriesView,
	getWorkOrderView,
} from "@/services/cdfViews";
import {
	CANVAS_ANNOTATION_CONTAINER,
	CANVAS_ITEM_TYPE,
	type CanvasFdmResourceType,
	fdmInstanceItem,
	type RcaCanvasLayoutPlan,
} from "@/services/rcaCanvasLayoutTypes";
import {
	catalogInstanceKey,
	type RcaDataCatalog,
} from "@/services/rcaDataCatalog";
import { normalizeEntityType } from "@/services/relatedAssets";
import type { ViewRef } from "@/services/views";

type RcaLayoutSlotKind =
	| "rcaHypothesisLabel"
	| "rcaHeader"
	| "stepSticky"
	| "stepData"
	| "stepMissingData";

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
export const RCA_SUMMARY_PREFIX = "RCA Summary: ";

/** Average character width as a fraction of font size (proportional sans-serif). */
const AVG_CHAR_WIDTH_RATIO = 0.55;

export function estimateStickyHeight(text: string): number {
	const lines = Math.ceil(text.length / 48);
	return Math.min(800, Math.max(200, 80 + lines * 22));
}

/** Convert a CSS font-size value to pixels (96 dpi). */
function parseFontSizeToPx(fontSize: string | number): number {
	if (typeof fontSize === "number") {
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

function estimateCharsPerLine(
	maxWidthPx: number,
	fontSize: string | number
): number {
	const fontSizePx = parseFontSizeToPx(fontSize);
	const avgCharWidth = fontSizePx * AVG_CHAR_WIDTH_RATIO;
	return Math.max(1, Math.floor(maxWidthPx / avgCharWidth));
}

/** Word-wrap plain text to an estimated line width at the given font size. */
export function wrapTextToWidth(
	text: string,
	maxWidthPx: number,
	fontSize: string | number = RCA_SUMMARY_FONT_SIZE
): string {
	const charsPerLine = estimateCharsPerLine(maxWidthPx, fontSize);
	const lines: string[] = [];

	for (const paragraph of text.split("\n")) {
		if (paragraph.length === 0) {
			lines.push("");
			continue;
		}

		const words = paragraph.split(/\s+/);
		let currentLine = "";

		for (const word of words) {
			const candidate = currentLine ? `${currentLine} ${word}` : word;
			if (candidate.length <= charsPerLine) {
				currentLine = candidate;
				continue;
			}

			if (currentLine) {
				lines.push(currentLine);
				currentLine = "";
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

	return lines.join("\n");
}

/** Layout height for a placed text annotation (single- or multi-line). */
export function textAnnotationLayoutHeight(item: CanvasItem): number {
	if (
		item.type !== CANVAS_ANNOTATION_CONTAINER ||
		item.annotationType !== TEXT_ANNOTATION_TYPE
	) {
		return 0;
	}

	const text = String(item.properties?.text ?? "");
	const style = item.properties?.style;
	const fontSize =
		style &&
		typeof style === "object" &&
		!Array.isArray(style) &&
		"fontSize" in style
			? (style as { fontSize?: string | number }).fontSize
			: DEFAULT_TEXT_FONT_SIZE;
	const lineHeight =
		style &&
		typeof style === "object" &&
		!Array.isArray(style) &&
		"lineHeight" in style &&
		typeof (style as { lineHeight?: number }).lineHeight === "number"
			? (style as { lineHeight: number }).lineHeight
			: 1.2;

	const lineCount = Math.max(1, text.split("\n").length);
	return Math.ceil(
		parseFontSizeToPx(fontSize ?? DEFAULT_TEXT_FONT_SIZE) *
			lineHeight *
			lineCount
	);
}

export function createCanvasCatalogIndex(catalog: RcaDataCatalog) {
	const assets = new Map<string, { type?: string }>();
	const primaryKey = catalogInstanceKey(
		catalog.primaryAsset.space,
		catalog.primaryAsset.externalId
	);
	assets.set(primaryKey, { type: "functionalLocation" });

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
		workOrders.set(wo.externalId, {
			space: wo.space,
			externalId: wo.externalId,
		});
	}

	return {
		assets,
		timeSeries,
		files,
		workOrders,
	};
}

export function viewForCatalogAsset(
	space: string,
	externalId: string,
	catalog: RcaDataCatalog,
	index: ReturnType<typeof createCanvasCatalogIndex>
): ViewRef {
	const key = catalogInstanceKey(space, externalId);
	if (
		key ===
		catalogInstanceKey(
			catalog.primaryAsset.space,
			catalog.primaryAsset.externalId
		)
	) {
		return getCanvasConfig().assetView;
	}

	const meta = index.assets.get(key);
	const entityType = normalizeEntityType(meta?.type);
	if (entityType === "equipment" || entityType === "equipmentTag") {
		return getEquipmentView();
	}
	return getCanvasConfig().assetView;
}

function resolveWorkOrderRef(
	externalId: string,
	index: ReturnType<typeof createCanvasCatalogIndex>
): { space: string; externalId: string } | null {
	const exact = index.workOrders.get(externalId);
	if (exact) return exact;

	for (const [key, ref] of index.workOrders) {
		if (key.includes(":")) continue;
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

const SIMPLE_FDM_RESOURCE_HANDLERS: Record<
	"timeseries" | "file",
	{
		getView: () => ViewRef;
		hasInCatalog: (
			index: ReturnType<typeof createCanvasCatalogIndex>,
			key: string
		) => boolean;
		droppedLabel: string;
	}
> = {
	timeseries: {
		getView: getTimeSeriesView,
		hasInCatalog: (index, key) => index.timeSeries.has(key),
		droppedLabel: "time series",
	},
	file: {
		getView: getFileView,
		hasInCatalog: (index, key) => index.files.has(key),
		droppedLabel: "file",
	},
};

export function buildFdmCanvasItem(
	ref: {
		resourceType: CanvasFdmResourceType;
		space: string;
		externalId: string;
		label?: string;
	},
	catalog: RcaDataCatalog,
	index: ReturnType<typeof createCanvasCatalogIndex>,
	warnings: string[]
): CanvasItem | null {
	if (ref.resourceType === "workorder") {
		const resolved = resolveWorkOrderRef(ref.externalId, index);
		if (!resolved) {
			warnings.push(`Dropped work order ref not in catalog: ${ref.externalId}`);
			return null;
		}
		const key = catalogInstanceKey(resolved.space, resolved.externalId);
		if (
			!index.workOrders.has(key) &&
			!index.workOrders.has(resolved.externalId)
		) {
			warnings.push(`Dropped work order: ${ref.externalId}`);
			return null;
		}
		return fdmInstanceItem(
			getWorkOrderView(),
			resolved,
			ref.label ?? resolved.externalId,
			{
				height: WORK_ORDER_CARD_HEIGHT,
				maxHeight: WORK_ORDER_CARD_HEIGHT,
			}
		);
	}

	const key = catalogInstanceKey(ref.space, ref.externalId);

	if (ref.resourceType === "asset") {
		if (!index.assets.has(key)) {
			warnings.push(`Dropped asset not in catalog: ${key}`);
			return null;
		}
		return buildCatalogAssetCanvasItem(
			ref.space,
			ref.externalId,
			catalog,
			index,
			ref.label
		);
	}

	const handler = SIMPLE_FDM_RESOURCE_HANDLERS[ref.resourceType];
	if (!handler.hasInCatalog(index, key)) {
		warnings.push(`Dropped ${handler.droppedLabel} not in catalog: ${key}`);
		return null;
	}
	return fdmInstanceItem(handler.getView(), ref, ref.label);
}

export function buildCatalogAssetCanvasItem(
	space: string,
	externalId: string,
	catalog: RcaDataCatalog,
	index: ReturnType<typeof createCanvasCatalogIndex>,
	label?: string
): CanvasItem {
	const view = viewForCatalogAsset(space, externalId, catalog, index);
	const assetMeta = catalog.assetsAndEquipment.find(
		(a) => a.space === space && a.externalId === externalId
	);

	return fdmInstanceItem(
		view,
		{ space, externalId },
		label ?? assetMeta?.name ?? externalId
	);
}

export function stickyNoteItem(text: string, width = STICKY_WIDTH): CanvasItem {
	const height = estimateStickyHeight(text);
	return {
		type: CANVAS_ANNOTATION_CONTAINER,
		containerId: getCanvasConfig().canvasAnnotationContainerId,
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

export function createRcaHypothesisLabelItem(
	hypothesisNumber: number
): CanvasItem {
	return textAnnotationItem(
		formatRcaHypothesisLabel(hypothesisNumber),
		{},
		{
			fontSize: RCA_HYPOTHESIS_LABEL_FONT_SIZE,
			fill: RCA_HYPOTHESIS_LABEL_FILL,
			zIndex: RCA_HYPOTHESIS_LABEL_Z_INDEX,
		}
	);
}

export function textAnnotationItem(
	text: string,
	layout: { x?: number; y?: number } = {},
	options?: {
		fontSize?: string | number;
		fill?: string;
		lineHeight?: number;
		zIndex?: number;
	}
): CanvasItem {
	return {
		type: CANVAS_ANNOTATION_CONTAINER,
		containerId: getCanvasConfig().canvasAnnotationContainerId,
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
		item.type === CANVAS_ITEM_TYPE &&
		item.viewExternalId === getWorkOrderView().externalId
	);
}

function pushStepDataGridSlots(
	slots: RcaCanvasLayoutSlot[],
	rowIndex: number,
	stepIndex: number,
	items: CanvasItem[]
): void {
	items.forEach((item, dataIndex) => {
		slots.push({
			rowIndex,
			stepIndex,
			kind: "stepData",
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
	workOrderItems: CanvasItem[]
): void {
	primaryItems.forEach((item, dataRow) => {
		slots.push({
			rowIndex,
			stepIndex,
			kind: "stepData",
			dataColumn: 0,
			dataRow,
			item,
		});
	});
	workOrderItems.forEach((item, dataRow) => {
		slots.push({
			rowIndex,
			stepIndex,
			kind: "stepData",
			dataColumn: 1,
			dataRow,
			item,
		});
	});
}

export function formatStepStickyText(
	stepNumber: number,
	question: string,
	answer: string
): string {
	return [`Why ${stepNumber}: ${question}`, `A: ${answer}`].join("\n");
}

function formatBulletedStickyText(header: string, items: string[]): string {
	return [header, ...items.map((item) => `• ${item}`)].join("\n");
}

function formatRcaHeaderText(
	stickyText: string,
	rootCauseStatement?: string
): string {
	const summary = stickyText.trim();
	const rootCause = rootCauseStatement?.trim();
	if (summary && rootCause) {
		return `${summary}\n\n${rootCause}`;
	}
	return summary || rootCause || "";
}

export function formatRcaSummaryText(
	stickyText: string,
	rootCauseStatement?: string
): string {
	return `${RCA_SUMMARY_PREFIX}${formatRcaHeaderText(stickyText, rootCauseStatement)}`;
}

export function rcaSummaryTextAnnotationItem(
	stickyText: string,
	rootCauseStatement?: string
): CanvasItem {
	const fullText = formatRcaSummaryText(stickyText, rootCauseStatement);
	const wrappedText = wrapTextToWidth(
		fullText,
		RCA_SUMMARY_TEXT_WIDTH,
		RCA_SUMMARY_FONT_SIZE
	);

	return textAnnotationItem(
		wrappedText,
		{},
		{
			fontSize: RCA_SUMMARY_FONT_SIZE,
			zIndex: RCA_SUMMARY_Z_INDEX,
		}
	);
}

export function resolveLayoutPlan(
	plan: RcaCanvasLayoutPlan,
	catalog: RcaDataCatalog
): ResolveLayoutPlanResult {
	const warnings: string[] = [];
	const index = createCanvasCatalogIndex(catalog);
	const slots: RcaCanvasLayoutSlot[] = [];

	const sortedRcas = [...plan.rcas].sort(
		(a, b) => a.groupNumber - b.groupNumber
	);

	sortedRcas.forEach((rca, rowIndex) => {
		slots.push({
			rowIndex,
			kind: "rcaHypothesisLabel",
			item: createRcaHypothesisLabelItem(rowIndex + 1),
		});

		if (rca.stickyNote?.text || rca.rootCauseStatement) {
			slots.push({
				rowIndex,
				kind: "rcaHeader",
				item: rcaSummaryTextAnnotationItem(
					// rca.stickyNote?.text ?? '',
					rca.rootCauseStatement ?? ""
				),
			});
		}

		const sortedSteps = [...rca.steps].sort(
			(a, b) => a.stepNumber - b.stepNumber
		);

		sortedSteps.forEach((step, stepIndex) => {
			const hasTextOnlyEvidence = (step.textOnlyEvidence?.length ?? 0) > 0;
			const hasMissingData = (step.missingData?.length ?? 0) > 0;

			slots.push({
				rowIndex,
				stepIndex,
				kind: "stepSticky",
				item: stickyNoteItem(
					formatStepStickyText(step.stepNumber, step.question, step.answer)
				),
			});

			const stepItems: CanvasItem[] = [];
			for (const ref of step.fdmRefs) {
				const item = buildFdmCanvasItem(ref, catalog, index, warnings);
				if (item) stepItems.push(item);
			}

			const workOrderItems = stepItems.filter(isWorkOrderCanvasItem);
			const primaryItems = stepItems.filter(
				(item) => !isWorkOrderCanvasItem(item)
			);

			if (hasTextOnlyEvidence && step.textOnlyEvidence) {
				primaryItems.push(
					stickyNoteItem(
						formatBulletedStickyText("Other evidence:", step.textOnlyEvidence),
						CARD_WIDTH
					)
				);
			}

			if (workOrderItems.length > 0) {
				pushStepDataSplitColumns(
					slots,
					rowIndex,
					stepIndex,
					primaryItems,
					workOrderItems
				);
			} else {
				pushStepDataGridSlots(slots, rowIndex, stepIndex, primaryItems);
			}

			if (hasMissingData && step.missingData) {
				slots.push({
					rowIndex,
					stepIndex,
					kind: "stepMissingData",
					item: stickyNoteItem(
						formatBulletedStickyText("Missing data:", step.missingData),
						CARD_WIDTH
					),
				});
			}
		});
	});

	return { slots, warnings };
}
