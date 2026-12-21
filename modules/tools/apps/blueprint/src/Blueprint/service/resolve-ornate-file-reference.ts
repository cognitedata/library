import { getCdmSpace, getCogniteFileView } from "@/utils/cdf/cdm-views";
import type { InstanceReference } from "@/utils/cdf/instance-reference";

/**
 * Resolve a CanvasShape.fileReference direct relation to a CogniteFile InstanceReference.
 */
export function resolveOrnateFileReference(ref: unknown): InstanceReference | undefined {
  if (!ref || typeof ref !== "object") return undefined;

  const o = ref as Record<string, unknown>;
  const externalId = typeof o.externalId === "string" ? o.externalId : undefined;
  if (!externalId) return undefined;

  const space = typeof o.space === "string" && o.space ? o.space : getCdmSpace();
  const cogniteFileView = getCogniteFileView();
  return {
    externalId,
    space,
    view: {
      space: cogniteFileView.space,
      externalId: cogniteFileView.externalId,
      version: cogniteFileView.version,
    },
    resourceType: "file",
  };
}
