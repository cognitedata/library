import type { ViewReference } from "@cognite/sdk";

import { resolveAppConfig } from "@/app-config/load";
import type {
	AppConfig,
	OptionalViewKey,
	RequiredViewKey,
	ViewKey,
	ViewReferenceConfig,
} from "@/app-config/types";

/**
 * CDF data model view references used by the app.
 *
 * The references come from the config node (`dataModel.views`). Asset intake search
 * targets and display metadata are built in `cdfViews.ts`.
 */

export type ViewRef = ViewReference;

export type { ViewKey };

/** Required views are always present; optional views only when the node configures them. */
export type Views = Record<RequiredViewKey, ViewRef> &
	Partial<Record<OptionalViewKey, ViewRef>>;

function toViewRef(ref: ViewReferenceConfig): ViewRef {
	return {
		type: "view",
		space: ref.space,
		externalId: ref.externalId,
		version: ref.version,
	};
}

/**
 * View references from the config node.
 *
 * @param config - Config to read; defaults to the installed config.
 */
export function getViews(config?: AppConfig): Views {
	const { views } = resolveAppConfig(config).dataModel;
	return {
		asset: toViewRef(views.asset),
		equipment: toViewRef(views.equipment),
		file: toViewRef(views.file),
		fileCategory: toViewRef(views.fileCategory),
		timeSeries: toViewRef(views.timeSeries),
		notification: toViewRef(views.notification),
		workOrder: toViewRef(views.workOrder),
		diagramAnnotation: toViewRef(views.diagramAnnotation),
		...(views.incident && { incident: toViewRef(views.incident) }),
		...(views.limsSamplePoint && {
			limsSamplePoint: toViewRef(views.limsSamplePoint),
		}),
		...(views.limsResult && { limsResult: toViewRef(views.limsResult) }),
	};
}

/** View reference accepted by instances.search / list / retrieve. */
export type DmsViewSource = ViewRef;

export function toDmsViewSource(
	view: Pick<ViewRef, "space" | "externalId" | "version">
): ViewRef {
	return {
		type: "view",
		space: view.space,
		externalId: view.externalId,
		version: view.version,
	};
}

export function getViewPropertyKey(view: ViewRef): string {
	return `${view.externalId}/${view.version}`;
}
