import type { ViewRef } from '@/services/views';

/**
 * Canvas builder types
 * Pure TypeScript interfaces - no React or UI dependencies
 */

export interface CanvasSummary {
  externalId: string;
  space: string;
  name: string;
}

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

export interface CanvasConfig {
  canvasSpaceCanvas: string;
  canvasSpaceInstance: string;
  canvasContainerCanvas: string;
  canvasInstanceContainerId: string;
  canvasAnnotationContainerId: string;
  assetView: ViewRef;
  resourceViews: Record<string, ViewRef>;
}
