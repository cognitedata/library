import type { ViewRef } from '@/services/views';

/**
 * Work Package Backend Types
 * Pure TypeScript interfaces - no React or UI dependencies
 */

// ============================================================================
// Asset Types
// ============================================================================

export interface CanvasSummary {
  externalId: string;
  space: string;
  name: string;
}

export interface Asset {
  assetExternalId: string;
  space: string;
  assetName?: string;
  description?: string;
  type?: string;
  category?: string;
  subcategory?: string;
  assetType?: string;
  criticality?: string;
  status?: string;
  location?: string;
  parentAsset?: string;
  parentAssetExternalId?: string;
  hierarchy?: string;
  specifications?: string;
  manufacturer?: string;
  model?: string;
  serialNumber?: string;
  installationDate?: string;
  operatingConditions?: string;
  capacity?: string;
  powerRating?: string;
  pressureRating?: string;
  temperatureRating?: string;
  flowRate?: string;
  dimensions?: string;
  weight?: string;
  material?: string;
  process?: string;
  area?: string;
  zone?: string;
  building?: string;
  floor?: string;
  room?: string;
}

// ============================================================================
// Resource Instance Types
// ============================================================================

export interface ResourceInstance {
  externalId: string;
  space: string;
  name?: string;
  description?: string;
  properties: Record<string, unknown>;
}

// ============================================================================
// Canvas Item Types
// ============================================================================

export interface CanvasItem {
  type: 'fdmInstance' | 'CanvasAnnotation';
  containerId: string;
  /** When set, used as the DMS annotation/node id instead of a generated UUID. */
  nodeInstanceId?: string;
  instanceExternalId?: string;
  instanceSpace?: string;
  viewExternalId?: string;
  viewSpace?: string;
  viewVersion?: string;
  label?: string;
  properties?: Record<string, unknown>;
  x?: number;
  y?: number;
  width?: number;
  height?: number;
  maxWidth?: number;
  maxHeight?: number;
  annotationType?: string;
  /** PDF/image overlay container for polyline vertices normalized 0–1. */
  overlayContainerId?: string | null;
}

// ============================================================================
// Configuration Types
// ============================================================================

export interface DataTypeConfig {
  displayName: string;
  viewId: ViewRef;
  properties: string[];
  assetRelationProperty: string;
  assetRelationIsArray: boolean;
}

export interface ResourceConfig {
  name: string;
  displayName: string;
  viewId: ViewRef;
  properties: string[];
  resourceName: string;
  trackingKey: string;
  assetRelationProperty: string;
  assetRelationIsArray: boolean;
}

export interface CanvasConfig {
  canvasSpaceCanvas: string;
  canvasSpaceInstance: string;
  canvasContainerCanvas: string;
  canvasInstanceContainerId: string;
  canvasAnnotationContainerId: string;
  assetView: ViewRef;
  resourceViews: Record<string, ViewRef>;
}

// ============================================================================
// Validation Types
// ============================================================================

export interface ValidationResult {
  success: boolean;
  canvasExists: boolean;
  itemsCount: number;
  expectedItemsCount: number;
  itemsMatchExpected: boolean;
  canvasId: string;
  errors: string[];
}

// ============================================================================
// Direct Resource Placement Types (no template)
// ============================================================================

export interface DirectWorkPackageInput {
  assetExternalId: string;
  assetSpace: string;
  canvasName: string;
  existingCanvasId?: string;
  /** Pre-fetched resources to place on the canvas. When provided, skips CDF resource queries. */
  resources?: Record<string, ResourceInstance[]>;
  onProgress?: (step: string, message: string) => void;
}

export interface DirectWorkPackageResult {
  canvasId: string;
  canvasLink: string;
  validation: ValidationResult;
  isUpdate: boolean;
  asset: Asset;
  resources: Record<string, ResourceInstance[]>;
  totalItemsPlaced: number;
}
