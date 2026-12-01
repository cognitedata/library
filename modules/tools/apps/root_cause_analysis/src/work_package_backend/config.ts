/**
 * Work Package Backend Configuration
 * Centralized view IDs and configuration - no React dependencies
 */

import type {
  CanvasConfig,
  DataTypeConfig,
  ResourceConfig,
} from './types';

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
// Data Type Registry
// ============================================================================

const DATA_TYPE_CONFIGS: Record<string, DataTypeConfig> = {
  file: {
    displayName: 'Files',
    viewId: FILE_VIEW_ID,
    properties: ['name', 'description', 'mimeType'],
    assetRelationProperty: 'assets',
    assetRelationIsArray: true,
  },
  timeseries: {
    displayName: 'Time Series',
    viewId: TIME_SERIES_VIEW_ID,
    properties: ['name', 'description', 'sourceUnit', 'engunits'],
    assetRelationProperty: 'assets',
    assetRelationIsArray: true,
  },
};

// ============================================================================
// Resource Configuration
// ============================================================================

export function getResourceConfigs(): Record<string, ResourceConfig> {
  const result: Record<string, ResourceConfig> = {};

  for (const [typeKey, cfg] of Object.entries(DATA_TYPE_CONFIGS)) {
    const displayNameLower = cfg.displayName.toLowerCase().replace(/ /g, '_');

    result[typeKey] = {
      name: typeKey,
      displayName: cfg.displayName,
      viewId: cfg.viewId,
      properties: cfg.properties,
      resourceName: displayNameLower,
      trackingKey: displayNameLower,
      assetRelationProperty: cfg.assetRelationProperty,
      assetRelationIsArray: cfg.assetRelationIsArray,
    };
  }

  return result;
}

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
