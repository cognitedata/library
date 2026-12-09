/**
 * Canvas builder configuration
 * Centralized view IDs and configuration - no React dependencies
 */

import { resolveAppConfig } from "@/app-config/load";
import type { AppConfig } from "@/app-config/types";
import { getViews, toViewRef, type ViewRef } from "@/services/views";
import type { CanvasConfig } from "./types";

export function getCanvasViewId(config?: AppConfig): ViewRef {
	return toViewRef(resolveAppConfig(config).canvas.canvasView);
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
