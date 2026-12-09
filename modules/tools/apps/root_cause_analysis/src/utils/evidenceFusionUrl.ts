import {
	getFileView,
	getNotificationView,
	getRelatedAssetView,
	getTimeSeriesView,
	getWorkOrderView,
} from "@/services/cdfViews";
import type { EvidencePreviewTarget } from "@/services/dataRetrievalTypes";
import type { ViewRef } from "@/services/views";
import {
	type DmsFusionLinkConfig,
	generateDmsFileFusionUrl,
	generateDmsInstanceFusionUrl,
} from "@/utils/fusionUrl";

const GENERIC_VIEW_FUSION_LINK: DmsFusionLinkConfig = {
	template: "DMSGenericView",
	hashStyle: "genericView",
};

function fusionUrlForView(
	view: ViewRef,
	externalId: string,
	instanceSpace: string
): string | null {
	return generateDmsInstanceFusionUrl(
		externalId,
		instanceSpace,
		view,
		GENERIC_VIEW_FUSION_LINK
	);
}

export function getEvidencePreviewFusionUrl(
	preview: EvidencePreviewTarget
): string | null {
	const { externalId, space } = preview.ref;
	if (!externalId || !space) {
		return null;
	}

	if (preview.kind === "file") {
		const fileView = getFileView();
		return generateDmsFileFusionUrl(
			externalId,
			space,
			fileView.space,
			fileView.version,
			fileView.externalId
		);
	}

	if (preview.kind === "relatedAsset") {
		return fusionUrlForView(
			getRelatedAssetView(preview.ref.type),
			externalId,
			space
		);
	}

	if (preview.kind === "notification") {
		return fusionUrlForView(getNotificationView(), externalId, space);
	}

	if (preview.kind === "workOrder") {
		return fusionUrlForView(getWorkOrderView(), externalId, space);
	}

	if (preview.kind === "timeSeries") {
		return fusionUrlForView(getTimeSeriesView(), externalId, space);
	}

	return null;
}
