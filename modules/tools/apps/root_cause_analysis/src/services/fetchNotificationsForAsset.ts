import type { CogniteClient, FilterDefinition } from "@cognite/sdk";
import { resolveAppConfig } from "@/app-config/load";

import {
	type CdfViewDefinition,
	getNotificationView,
	type NotificationAssetRelation,
} from "@/services/cdfViews";
import type { CatalogInstanceRef } from "@/services/rcaDataCatalog";
import { getViewPropertyKey, toDmsViewSource } from "@/services/views";
import { cdfTaskRunner } from "@/shared/utils/semaphore";

export interface FetchNotificationsResult {
	notifications: CatalogInstanceRef[];
	warning?: string;
}

function readViewProperties(
	properties:
		| Record<string, Record<string, Record<string, unknown>>>
		| undefined,
	viewKey: string,
	space: string
): Record<string, unknown> {
	return properties?.[space]?.[viewKey] ?? {};
}

function formatTimestamp(value: unknown): string | undefined {
	if (typeof value === "string" && value.trim()) {
		const ms = Date.parse(value);
		if (!Number.isNaN(ms)) return value;
	}
	if (typeof value === "number" && Number.isFinite(value)) {
		return new Date(value).toISOString();
	}
	return undefined;
}

function toNotificationCatalogRef(
	space: string,
	externalId: string,
	props: Record<string, unknown>
): CatalogInstanceRef {
	const name =
		(typeof props.name === "string" && props.name.trim()) ||
		(typeof props.title === "string" && props.title.trim()) ||
		undefined;
	const description =
		typeof props.description === "string" ? props.description : undefined;
	const sourceCreatedTime =
		formatTimestamp(props.sourceCreatedTime) ??
		formatTimestamp(props.startTime) ??
		formatTimestamp(props.scheduledStartTime);

	return {
		space,
		externalId,
		...(name ? { name } : {}),
		...(description ? { description } : {}),
		...(sourceCreatedTime ? { sourceCreatedTime } : {}),
	};
}

function buildAssetRelationFilter(
	viewSpace: string,
	viewKey: string,
	relation: NotificationAssetRelation,
	assetRef: { space: string; externalId: string }
): FilterDefinition {
	const propertyPath = [viewSpace, viewKey, relation.property];

	if (relation.cardinality === "list") {
		return {
			containsAny: {
				property: propertyPath,
				values: [assetRef],
			},
		};
	}

	return {
		equals: {
			property: propertyPath,
			value: assetRef,
		},
	};
}

function catalogInstanceKey(space: string, externalId: string): string {
	return `${space}:${externalId}`;
}

type AssetRef = { space: string; externalId: string };

function refsForAssetRelation(
	relation: NotificationAssetRelation,
	primaryAsset: AssetRef,
	relatedEquipment: ReadonlyArray<AssetRef>
): readonly AssetRef[] {
	switch (relation.refSource) {
		case "relatedEquipment":
			return relatedEquipment;
		case "primaryAsset":
			return [primaryAsset];
	}
}

export function buildNotificationAssetRelationFilters(
	view: Pick<CdfViewDefinition, "space" | "assetRelations">,
	viewKey: string,
	primaryAsset: AssetRef,
	relatedEquipment: ReadonlyArray<AssetRef> = []
): FilterDefinition[] {
	const relations = view.assetRelations ?? [];
	const filters: FilterDefinition[] = [];

	for (const relation of relations) {
		for (const ref of refsForAssetRelation(
			relation,
			primaryAsset,
			relatedEquipment
		)) {
			filters.push(
				buildAssetRelationFilter(view.space, viewKey, relation, ref)
			);
		}
	}

	return filters;
}

/**
 * List NOTIFICATION_VIEW instances linked to an asset for the canvas timeline.
 *
 * Queries NOTIFICATION_VIEW where configured asset-relation properties
 * reference the investigation asset. In the shipped Cognite Core mapping this is CogniteNotification.asset
 * (a single direct relation — `equals`).
 *
 * Returns an empty list (with optional warning) when the view is unavailable or
 * has no linked instances, so canvas export can still complete without a timeline.
 */
export async function fetchNotificationsForAsset(
	sdk: CogniteClient,
	assetSpace: string,
	assetExternalId: string,
	relatedEquipment: ReadonlyArray<{ space: string; externalId: string }> = []
): Promise<FetchNotificationsResult> {
	const view = getNotificationView();

	const viewKey = getViewPropertyKey({
		type: "view",
		space: view.space,
		externalId: view.externalId,
		version: view.version,
	});

	const assetRef = { space: assetSpace, externalId: assetExternalId };
	const relationFilters = buildNotificationAssetRelationFilters(
		view,
		viewKey,
		assetRef,
		relatedEquipment
	);

	if (relationFilters.length === 0) {
		return { notifications: [] };
	}

	try {
		// Retain instances.list: direct-relation equals/containsAny/or filter (not a text search), and instances.query returns a different response shape.
		const response = await cdfTaskRunner.schedule(() =>
			sdk.instances.list({
				instanceType: "node",
				sources: [{ source: toDmsViewSource(view) }],
				filter:
					relationFilters.length === 1
						? relationFilters[0]
						: { or: relationFilters },
				limit: resolveAppConfig().limits.assetNotificationsMax,
			})
		);

		const seen = new Set<string>();
		const notifications: CatalogInstanceRef[] = [];

		for (const item of response.items) {
			const key = catalogInstanceKey(item.space, item.externalId);
			if (seen.has(key)) continue;
			seen.add(key);

			const props = readViewProperties(
				item.properties as
					| Record<string, Record<string, Record<string, unknown>>>
					| undefined,
				viewKey,
				view.space
			);
			notifications.push(
				toNotificationCatalogRef(item.space, item.externalId, props)
			);
		}

		return { notifications };
	} catch (err: unknown) {
		const message = err instanceof Error ? err.message : String(err);
		return {
			notifications: [],
			warning: `Notification timeline skipped: ${message}`,
		};
	}
}
