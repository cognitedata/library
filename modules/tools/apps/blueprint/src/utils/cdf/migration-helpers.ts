/**
 * Migration helpers for legacy blueprint data
 *
 * These helpers migrate old blueprint structures to new formats,
 * particularly for file references that now include full instance metadata.
 */

import { BLUEPRINT_SPACE } from "./blueprint-views";
import { getCogniteFileView } from "./cdm-views";
import type { InstanceReference } from "./instance-reference";

/**
 * Migrates legacy file references to new instance reference format
 *
 * Legacy format: { externalId: string, id?: string }
 * New format: { externalId, space, view: {...}, id, resourceType }
 */
export function migrateFileReference(
  legacyRef: { externalId: string; space?: string; id?: string | number } | InstanceReference
): InstanceReference {
  // Already in new format - has both view and space properties
  if ("view" in legacyRef && "space" in legacyRef) {
    return legacyRef as InstanceReference;
  }

  // Preserve the input space if provided — do NOT hardcode BLUEPRINT_SPACE, which would
  // break annotation queries for files in cdf_cdm (system space) by switching them to
  // sp_blueprint_datamodel (non-system), causing "system spaces inconsistently" 400 errors.
  const space = (legacyRef as { space?: string }).space ?? BLUEPRINT_SPACE;
  return {
    externalId: legacyRef.externalId,
    space,
    view: {
      space: getCogniteFileView().space,
      externalId: getCogniteFileView().externalId,
      version: getCogniteFileView().version,
    },
    id: (legacyRef as { id?: string | number }).id as string | undefined,
    resourceType: "file",
  };
}

export interface OrnateShapeWithAttrs {
  attrs?: {
    type?: string;
    fileReference?:
      | { externalId: string; space?: string; id?: string | number }
      | InstanceReference;
    [key: string]: unknown;
  };
  [key: string]: unknown;
}

/**
 * Migrates all file references in ornate shapes array
 *
 * Processes FILE_URL shapes and updates their fileReference property
 * to include full instance metadata.
 */
export function migrateOrnateShapesFileReferences(
  ornateShapes: OrnateShapeWithAttrs[]
): OrnateShapeWithAttrs[] {
  if (!Array.isArray(ornateShapes)) {
    return [];
  }

  return ornateShapes.map((shape) => {
    // Only process FILE_URL shapes with fileReference
    if (shape.attrs?.type === "FILE_URL" && shape.attrs?.fileReference) {
      return {
        ...shape,
        attrs: {
          ...shape.attrs,
          fileReference: migrateFileReference(shape.attrs.fileReference),
        },
      };
    }
    return shape;
  });
}
