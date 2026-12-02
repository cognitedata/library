/**
 * Canvas builder configuration
 * Centralized view IDs and configuration - no React dependencies
 */

import { resolveAppConfig } from "@/app-config/load";
import type { AppConfig } from "@/app-config/types";
import { getViews, type ViewRef } from "@/services/views";
import type { CanvasConfig } from "./types";

// ============================================================================
// Canvas View IDs and Configuration (from the config node)
// ============================================================================

function toViewId(ref: {
	space: string;
	externalId: string;
	version: string;
}): ViewRef {
	return {
		type: "view",
		space: ref.space,
		externalId: ref.externalId,
		version: ref.version,
	};
}

export function getCanvasViewId(config?: AppConfig): ViewRef {
	return toViewId(resolveAppConfig(config).canvas.canvasView);
}

export function getCanvasInstanceViewId(config?: AppConfig): ViewRef {
	return toViewId(resolveAppConfig(config).canvas.instanceView);
}

export function getCanvasAnnotationViewId(config?: AppConfig): ViewRef {
	return toViewId(resolveAppConfig(config).canvas.annotationView);
}

/** Canvas spaces, container ids (the canvas view external ids) and the asset and resource views. */
export function getCanvasConfig(config?: AppConfig): CanvasConfig {
	const resolved = resolveAppConfig(config);
	const views = getViews(resolved);
	return {
		canvasSpaceCanvas: resolved.canvas.schemaSpace,
		canvasSpaceInstance: resolved.canvas.instanceSpace,
		canvasContainerCanvas: resolved.canvas.canvasView.externalId,
		canvasInstanceContainerId: resolved.canvas.instanceView.externalId,
		canvasAnnotationContainerId: resolved.canvas.annotationView.externalId,
		assetView: views.asset,
		resourceViews: { file: views.file, timeseries: views.timeSeries },
	};
}
// ============================================================================
// Utility Functions
// ============================================================================

export function viewIdToSource(
	viewId: Pick<ViewRef, "space" | "externalId" | "version">
) {
	return {
		source: {
			type: "view" as const,
			space: viewId.space,
			externalId: viewId.externalId,
			version: viewId.version,
		},
	};
}

export function getViewKey(viewId: ViewRef): string {
	return `${viewId.externalId}/${viewId.version}`;
}
