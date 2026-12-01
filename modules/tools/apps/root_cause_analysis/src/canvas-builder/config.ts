/**
 * Canvas builder configuration
 * Centralized view IDs and configuration - no React dependencies
 */

import type { CanvasConfig } from './types';

import { ASSET_VIEW, FILE_VIEW, TIMESERIES_VIEW } from '@/services/cdfViews';
import type { ViewRef } from '@/services/views';


// ============================================================================
// Core CDM View IDs
// ============================================================================

const TIME_SERIES_VIEW_ID: ViewRef = TIMESERIES_VIEW;
const FILE_VIEW_ID: ViewRef = FILE_VIEW;

// ============================================================================
// Canvas View IDs
// ============================================================================

const CANVAS_SPACE_CANVAS = 'cdf_industrial_canvas';
const CANVAS_CONTAINER_CANVAS = 'Canvas';

export const CANVAS_VIEW_ID: ViewRef = {
  type: 'view',
  space: CANVAS_SPACE_CANVAS,
  externalId: CANVAS_CONTAINER_CANVAS,
  version: 'v7',
};

export const CANVAS_INSTANCE_VIEW_ID: ViewRef = {
  type: 'view',
  space: CANVAS_SPACE_CANVAS,
  externalId: 'FdmInstanceContainerReference',
  version: 'v1',
};

export const CANVAS_ANNOTATION_VIEW_ID: ViewRef = {
  type: 'view',
  space: CANVAS_SPACE_CANVAS,
  externalId: 'CanvasAnnotation',
  version: 'v1',
};

// ============================================================================
// Canvas Configuration
// ============================================================================

const ASSET_VIEW_ID: ViewRef = ASSET_VIEW;

export const DEFAULT_CANVAS_CONFIG: CanvasConfig = {
  canvasSpaceCanvas: 'cdf_industrial_canvas',
  canvasSpaceInstance: 'IndustrialCanvasInstanceSpace',
  canvasContainerCanvas: 'Canvas',
  canvasInstanceContainerId: 'FdmInstanceContainerReference',
  canvasAnnotationContainerId: 'CanvasAnnotation',
  assetView: ASSET_VIEW_ID,
  resourceViews: {
    file: FILE_VIEW_ID,
    timeseries: TIME_SERIES_VIEW_ID,
  },
};

// ============================================================================
// Utility Functions
// ============================================================================

export function viewIdToSource(viewId: Pick<ViewRef, 'space' | 'externalId' | 'version'>) {
  return {
    source: {
      type: 'view' as const,
      space: viewId.space,
      externalId: viewId.externalId,
      version: viewId.version,
    },
  };
}

export function getViewKey(viewId: ViewRef): string {
  return `${viewId.externalId}/${viewId.version}`;
}
