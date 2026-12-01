/**
 * Work Package Backend
 *
 * Framework-agnostic backend module for generating CDF industrial canvas
 * work packages. No React, Zustand, or browser-specific dependencies.
 *
 * Usage:
 *   import { generateWorkPackage } from "./work_package_backend";
 *
 *   const result = await generateWorkPackage(client, project, {
 *     workOrderIdentifier: "WO-12345",
 *     canvasName: "Pump Maintenance Package",
 *   });
 *
 *   console.log(result.canvasLink);
 */

// Orchestrators (primary entry points)
export { generateWorkPackageDirect } from './services/orchestrator';

export {
  appendCanvasItems,
  appendPlacedCanvasItems,
  createEmptyCanvas,
  findCanvasesByName,
  findCanvasesByNamePrefix,
  generateCanvasLink,
  resetCanvasShell,
  resolveCanvasFusionLink,
  selectUniqueCanvasName,
  uniqueCanvasName,
} from './services/canvas-builder';

export {
  layoutItemsInColumns,
  loadExistingCanvasRects,
} from './services/canvas-layout';
export type { ColumnLayoutEntry, LayoutRect } from './services/canvas-layout';

export { DEFAULT_CANVAS_CONFIG } from './config';

// Types
export type {
  CanvasSummary,
  DirectWorkPackageResult,
} from './types';

// Configuration
// Constants
// Individual services (for fine-grained control)
export {} from // Work order

// Templates

// Resources

// AI agent

// Canvas builder

'./services';

// Utilities
