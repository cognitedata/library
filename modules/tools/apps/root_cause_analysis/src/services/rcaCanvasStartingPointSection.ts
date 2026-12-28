/**
 * Incident summary band at the top of a new RCA industrial canvas.
 *
 * Places the problem statement sticky first, followed by the intake
 * notification (when present) and primary asset so investigation context
 * is visible before 5-whys pathways.
 */

import { NOTIFICATION_FDM_Z_INDEX } from "@/canvas-builder/constants";
import {
	CARD_HEIGHT,
	NOTIFICATION_CARD_HEIGHT,
} from "@/canvas-builder/services/canvas-layout";
import type { CanvasItem } from "@/canvas-builder/types";
import { getInstanceKindView } from "@/services/cdfViews";
import {
	HYPOTHESIS_LABEL_GAP,
	type PlaceCardOptions,
	titledCardRow,
} from "@/services/rcaCanvasLayoutGeometry";
import {
	buildCatalogAssetCanvasItem,
	createCanvasCatalogIndex,
	STICKY_WIDTH,
	stickyNoteItem,
} from "@/services/rcaCanvasLayoutResolver";
import { fdmInstanceItem } from "@/services/rcaCanvasLayoutTypes";
import type { RcaDataCatalog } from "@/services/rcaDataCatalog";
import type { StartingPointData } from "@/types/startingPoint";

export type RcaCanvasStartingPoint = Partial<StartingPointData>;

export interface StartingPointSectionResult {
	items: CanvasItem[];
	sectionHeight: number;
}

const SECTION_TITLE = "Incident Summary";
const PROBLEM_STATEMENT_PREFIX = "Problem Statement:\n";

export function buildStartingPointSection(
	catalog: RcaDataCatalog,
	startingPoint: RcaCanvasStartingPoint,
	startY: number
): StartingPointSectionResult {
	const cards: Array<{ item: CanvasItem; opts?: PlaceCardOptions }> = [];

	const problemDescription = startingPoint.problemDescription?.trim() ?? "";
	if (problemDescription) {
		cards.push({
			item: stickyNoteItem(
				`${PROBLEM_STATEMENT_PREFIX}${problemDescription}`,
				STICKY_WIDTH
			),
		});
	}

	const notification = startingPoint.notification;
	if (notification) {
		cards.push({
			item: fdmInstanceItem(
				getInstanceKindView("notification"),
				notification,
				notification.title || notification.externalId
			),
			opts: {
				height: NOTIFICATION_CARD_HEIGHT,
				maxHeight: NOTIFICATION_CARD_HEIGHT,
				zIndex: NOTIFICATION_FDM_Z_INDEX,
			},
		});
	}

	const index = createCanvasCatalogIndex(catalog);
	const asset = catalog.primaryAsset;
	cards.push({
		item: buildCatalogAssetCanvasItem(
			asset.space,
			asset.externalId,
			catalog,
			index,
			asset.name
		),
	});

	return titledCardRow({
		title: SECTION_TITLE,
		startY,
		gap: HYPOTHESIS_LABEL_GAP,
		minRowHeight: CARD_HEIGHT,
		cards,
	});
}
