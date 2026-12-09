/**
 * Horizontal notification timeline between RCA rows and the primary-asset section.
 */

import {
	NOTIFICATION_FDM_Z_INDEX,
	NOTIFICATION_TIMELINE_TITLE_Z_INDEX,
} from "@/canvas-builder/constants";
import {
	CARD_WIDTH,
	NOTIFICATION_CARD_HEIGHT,
} from "@/canvas-builder/services/canvas-layout";
import type { CanvasItem } from "@/canvas-builder/types";
import { getNotificationView } from "@/services/cdfViews";
import {
	createStepFlowArrow,
	placeTextLabel,
	ROW_HEADER_GAP,
	SECTION_TITLE_FILL,
	SECTION_TITLE_FONT_SIZE,
	STEP_DATA_GAP,
} from "@/services/rcaCanvasLayoutGeometry";
import {
	estimateStickyHeight,
	textAnnotationItem,
} from "@/services/rcaCanvasLayoutResolver";
import { fdmInstanceItem } from "@/services/rcaCanvasLayoutTypes";
import type {
	CatalogInstanceRef,
	RcaDataCatalog,
} from "@/services/rcaDataCatalog";

export interface NotificationTimelineSectionResult {
	items: CanvasItem[];
	sectionHeight: number;
}

const SECTION_TITLE = "Notification Timeline";
/**
 * Minimum header band matching the legacy sticky-note section (estimateStickyHeight floor).
 * Keeps notification cards at the same Y as before the text-label change so they are not
 * covered by RCA stickies above when vertical layout is tight.
 */
const LEGACY_TIMELINE_HEADER_BAND_HEIGHT =
	estimateStickyHeight("Notifications");
const NOTIFICATION_GAP = STEP_DATA_GAP;

function parseSourceCreatedTimeMs(ref: CatalogInstanceRef): number {
	const raw = ref.sourceCreatedTime;
	if (typeof raw !== "string" || !raw.trim()) return Number.POSITIVE_INFINITY;
	const ms = Date.parse(raw);
	return Number.isNaN(ms) ? Number.POSITIVE_INFINITY : ms;
}

export function sortNotificationsBySourceCreatedTime(
	notifications: CatalogInstanceRef[]
): CatalogInstanceRef[] {
	return [...notifications].sort((a, b) => {
		const timeA = parseSourceCreatedTimeMs(a);
		const timeB = parseSourceCreatedTimeMs(b);
		if (timeA !== timeB) return timeA - timeB;
		return a.externalId.localeCompare(b.externalId);
	});
}

function placeNotificationCard(
	ref: CatalogInstanceRef,
	x: number,
	y: number,
	nodeInstanceId: string
): CanvasItem {
	return fdmInstanceItem(
		getNotificationView(),
		ref,
		ref.name ?? ref.externalId,
		{
			properties: { zIndex: NOTIFICATION_FDM_Z_INDEX },
			x,
			y,
			width: CARD_WIDTH,
			height: NOTIFICATION_CARD_HEIGHT,
			maxWidth: 600,
			maxHeight: NOTIFICATION_CARD_HEIGHT,
			nodeInstanceId,
		}
	);
}

export function buildNotificationTimelineSection(
	catalog: RcaDataCatalog,
	startY: number
): NotificationTimelineSectionResult {
	const sorted = sortNotificationsBySourceCreatedTime(catalog.notifications);
	if (sorted.length === 0) {
		return { items: [], sectionHeight: 0 };
	}

	const items: CanvasItem[] = [];
	const headerBandHeight = LEGACY_TIMELINE_HEADER_BAND_HEIGHT;
	items.push(
		placeTextLabel(
			textAnnotationItem(
				SECTION_TITLE,
				{},
				{
					fontSize: SECTION_TITLE_FONT_SIZE,
					fill: SECTION_TITLE_FILL,
					zIndex: NOTIFICATION_TIMELINE_TITLE_Z_INDEX,
				}
			),
			0,
			startY
		)
	);

	const cardsY = startY + headerBandHeight + ROW_HEADER_GAP;
	const nodeInstanceIds: string[] = [];

	sorted.forEach((notification, index) => {
		const x = index * (CARD_WIDTH + NOTIFICATION_GAP);
		const nodeInstanceId = crypto.randomUUID();
		nodeInstanceIds.push(nodeInstanceId);
		items.push(placeNotificationCard(notification, x, cardsY, nodeInstanceId));
	});

	for (let i = 0; i < nodeInstanceIds.length - 1; i++) {
		items.push(createStepFlowArrow(nodeInstanceIds[i], nodeInstanceIds[i + 1]));
	}

	const sectionHeight =
		headerBandHeight + ROW_HEADER_GAP + NOTIFICATION_CARD_HEIGHT;
	return { items, sectionHeight };
}
