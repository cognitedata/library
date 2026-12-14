import type { OrnateFileAnnotation } from "./types";

/** Legacy `diagrams.FileLink` and DMS edges whose endNode resolves to CogniteFile. */
export function isFileLinkAnnotation(annotation: OrnateFileAnnotation): boolean {
  return annotation.resourceType === "File" || Boolean(annotation.metadata?.fileExternalId);
}

/** Asset annotations that become linked `.drawing` shapes (matches Blueprint canvas filters). */
export function isDiagramDisplayAnnotation(annotation: OrnateFileAnnotation): boolean {
  if (isFileLinkAnnotation(annotation)) return false;
  if (annotation.metadata?.status === "rejected") return false;
  const rt = annotation.resourceType?.toLowerCase();
  if (rt === "unknown") return false;
  return rt === "asset" && Boolean(annotation.metadata?.assetExternalId);
}

export function excludeFileLinkAnnotations(
  annotations: OrnateFileAnnotation[]
): OrnateFileAnnotation[] {
  return annotations.filter((a) => !isFileLinkAnnotation(a));
}

/** Annotations safe to return from CDF fetch — assets only, no FileLink/Unknown overlays. */
export function filterAnnotationsForDiagramDisplay(
  annotations: OrnateFileAnnotation[]
): OrnateFileAnnotation[] {
  return annotations.filter(isDiagramDisplayAnnotation);
}
