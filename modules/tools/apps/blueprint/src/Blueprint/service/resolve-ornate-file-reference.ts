import type { BackgroundFileInstance } from "@/utils/cdf/blueprint-types";
import { BLUEPRINT_SPACE } from "@/utils/cdf/blueprint-views";
import { getCdmSpace, getCogniteFileView } from "@/utils/cdf/cdm-views";
import type { InstanceReference } from "@/utils/cdf/instance-reference";
import { migrateFileReference } from "@/utils/cdf/migration-helpers";

const BACKGROUND_FILE_BGFILE_MARKER = "_bgfile_";

function isCogniteFileView(view: unknown): boolean {
  if (!view || typeof view !== "object") return false;
  const extId = (view as { externalId?: unknown }).externalId;
  return extId === getCogniteFileView().externalId || extId === "CogniteFile";
}

function backgroundFileToInstanceReference(bg: BackgroundFileInstance): InstanceReference {
  return {
    externalId: bg.fileExternalId,
    space: bg.instanceSpace || getCdmSpace(),
    view: {
      space: bg.viewSpace || getCogniteFileView().space,
      externalId: bg.viewExternalId || getCogniteFileView().externalId,
      version: bg.viewVersion || getCogniteFileView().version,
    },
    resourceType: "file",
  };
}

function parseCogniteFileIdFromBackgroundNodeExternalId(
  backgroundNodeExternalId: string
): string | undefined {
  const idx = backgroundNodeExternalId.indexOf(BACKGROUND_FILE_BGFILE_MARKER);
  if (idx < 0) return undefined;
  const fileExtId = backgroundNodeExternalId.slice(idx + BACKGROUND_FILE_BGFILE_MARKER.length);
  return fileExtId.length > 0 ? fileExtId : undefined;
}

/**
 * CanvasShape.fileReference is often a direct relation to BackgroundFile (blueprint space).
 * PDF download requires CogniteFile space/externalId — resolve via loaded BackgroundFile nodes.
 */
export function resolveOrnateFileReference(
  ref: unknown,
  backgroundById: ReadonlyMap<string, BackgroundFileInstance>
): InstanceReference | undefined {
  if (!ref || typeof ref !== "object") return undefined;

  const o = ref as Record<string, unknown>;
  const externalId = typeof o.externalId === "string" ? o.externalId : undefined;
  if (!externalId) return undefined;

  const space = typeof o.space === "string" ? o.space : undefined;

  if (isCogniteFileView(o.view)) {
    return migrateFileReference({
      externalId,
      space: space || getCdmSpace(),
      id: o.id as string | number | undefined,
    });
  }

  if (space === BLUEPRINT_SPACE) {
    const bg = backgroundById.get(externalId);
    if (bg?.fileExternalId) {
      return backgroundFileToInstanceReference(bg);
    }
    const parsedFileExtId = parseCogniteFileIdFromBackgroundNodeExternalId(externalId);
    if (parsedFileExtId) {
      return {
        externalId: parsedFileExtId,
        space: getCdmSpace(),
        view: {
          space: getCogniteFileView().space,
          externalId: getCogniteFileView().externalId,
          version: getCogniteFileView().version,
        },
        resourceType: "file",
      };
    }
    return undefined;
  }

  if (space) {
    return migrateFileReference({
      externalId,
      space,
      id: o.id as string | number | undefined,
    });
  }

  return undefined;
}

export function buildBackgroundFileByIdMap(
  backgroundFiles: BackgroundFileInstance[]
): Map<string, BackgroundFileInstance> {
  return new Map(backgroundFiles.map((f) => [f.externalId, f]));
}

/** Normalize display names / CDF file externalIds for fuzzy matching (PS8-SFD.pdf ↔ PS8-SFD). */
export function normalizeFileMatchKey(name: string): string {
  const trimmed = name.trim().toLowerCase();
  return trimmed.endsWith(".pdf") ? trimmed.slice(0, -4) : trimmed;
}

/**
 * Match FILE_URL label fileName to a loaded BackgroundFile when CanvasShape.fileReference is missing.
 */
export function resolveOrnateFileReferenceByDisplayName(
  displayName: string | undefined,
  backgroundFiles: readonly BackgroundFileInstance[]
): InstanceReference | undefined {
  if (!displayName?.trim()) return undefined;
  const key = normalizeFileMatchKey(displayName);
  for (const bg of backgroundFiles) {
    if (!bg.fileExternalId) continue;
    const fileKey = normalizeFileMatchKey(bg.fileExternalId);
    if (fileKey === key || bg.fileExternalId === displayName.trim()) {
      return backgroundFileToInstanceReference(bg);
    }
    if (`${bg.fileExternalId}.pdf`.toLowerCase() === displayName.trim().toLowerCase()) {
      return backgroundFileToInstanceReference(bg);
    }
  }
  return undefined;
}

/** Legacy shapes often only persisted fileName; CDF externalId is frequently the filename. */
export function cogniteFileIdCandidatesFromDisplayName(fileName: string): string[] {
  const trimmed = fileName.trim();
  if (!trimmed) return [];
  const candidates = new Set<string>([trimmed]);
  if (!/\.pdf$/i.test(trimmed)) {
    candidates.add(`${trimmed}.pdf`);
  }
  const withoutExt = trimmed.replace(/\.pdf$/i, "");
  if (withoutExt && withoutExt !== trimmed) {
    candidates.add(withoutExt);
  }
  return [...candidates];
}

export function resolveOrnateFileReferenceFromDisplayName(
  displayName: string | undefined,
  backgroundFiles: readonly BackgroundFileInstance[]
): InstanceReference | undefined {
  // Only resolve via backgroundFiles — do NOT speculatively guess space/externalId from displayName.
  // A guessed instanceId (space=cdf_cdm, externalId=filename) almost always 400s on getDownloadUrls
  // for classic CDF files that are not DM-managed instances.
  return resolveOrnateFileReferenceByDisplayName(displayName, backgroundFiles);
}
