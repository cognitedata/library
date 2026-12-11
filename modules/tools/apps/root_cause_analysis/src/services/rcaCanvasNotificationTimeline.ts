/**
 * Horizontal notification timeline between RCA rows and the primary-asset section.
 */

import { NOTIFICATION_FDM_Z_INDEX } from "@/canvas-builder/constants";
import { NOTIFICATION_CARD_HEIGHT } from "@/canvas-builder/services/canvas-layout";
import type { CanvasItem } from "@/canvas-builder/types";
import { getInstanceKindView } from "@/services/cdfViews";
import {
	ROW_HEADER_GAP,
	titledCardRow,
} from "@/services/rcaCanvasLayoutGeometry";
import { estimateStickyHeight } from "@/services/rcaCanvasLayoutResolver";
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

export function buildNotificationTimelineSection(
	catalog: RcaDataCatalog,
	startY: number
): NotificationTimelineSectionResult {
	const sorted = sortNotificationsBySourceCreatedTime(catalog.notifications);
	if (sorted.length === 0) {
		return { items: [], sectionHeight: 0 };
	}

	return titledCardRow({
		title: SECTION_TITLE,
		startY,
		gap: ROW_HEADER_GAP,
		headerBandHeight: LEGACY_TIMELINE_HEADER_BAND_HEIGHT,
		connectArrows: true,
		cards: sorted.map((notification) => ({
			item: fdmInstanceItem(
				getInstanceKindView("notification"),
				notification,
				notification.name ?? notification.externalId
			),
			opts: {
				height: NOTIFICATION_CARD_HEIGHT,
				maxHeight: NOTIFICATION_CARD_HEIGHT,
				zIndex: NOTIFICATION_FDM_Z_INDEX,
			},
		})),
	});
}
