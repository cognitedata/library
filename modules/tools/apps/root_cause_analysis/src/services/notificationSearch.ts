import type { CogniteClient } from "@cognite/sdk";
import { resolveAppConfig } from "@/app-config/load";
import {
	dedupeNodesByRef,
	fetchNodeByExternalId,
	searchNodesByExternalIdPrefix,
	searchNodesByViewPropertyPrefix,
} from "@/services/cdfInstanceQuery";
import { getNotificationView } from "@/services/cdfViews";
import { mapNodeToStartingPointNotification } from "@/services/notificationMapper";
import type { StartingPointNotification } from "@/types/startingPoint";

function sortNotifications(
	left: StartingPointNotification,
	right: StartingPointNotification
): number {
	const leftDate = left.dueDate ?? "";
	const rightDate = right.dueDate ?? "";
	if (!leftDate) return 1;
	if (!rightDate) return -1;
	return rightDate.localeCompare(leftDate);
}

export async function fetchNotificationByExternalId(
	client: CogniteClient,
	externalId: string
): Promise<StartingPointNotification | null> {
	const node = await fetchNodeByExternalId(
		client,
		getNotificationView(),
		externalId
	);
	if (!node) return null;
	return mapNodeToStartingPointNotification(node);
}

export async function searchNotificationsByPrefix(
	client: CogniteClient,
	query: string,
	limit = resolveAppConfig().limits.notificationSearchLimit
): Promise<StartingPointNotification[]> {
	const perLegLimit = Math.max(limit, 1);
	const [byExternalId, byName] = await Promise.all([
		searchNodesByExternalIdPrefix(
			client,
			getNotificationView(),
			query,
			perLegLimit
		),
		searchNodesByViewPropertyPrefix(
			client,
			getNotificationView(),
			"name",
			query,
			perLegLimit
		),
	]);

	return dedupeNodesByRef([...byExternalId, ...byName])
		.filter((item) => item.instanceType === "node")
		.map(mapNodeToStartingPointNotification)
		.sort(sortNotifications)
		.slice(0, limit);
}
