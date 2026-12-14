import { canonicalDiagramAnnotationId } from "@/Blueprint/utils/annotation-canvas";
import type { OrnateFileAnnotation } from "@/ornate/shapes/file-url/types";

import type { FetchAnnotations } from "./annotation-source";

type FileReference = { space: string; externalId: string };

export type AnnotationStore = {
  /** Reads like the fetch it wraps, and remembers what a fresh read of a file returned. */
  fetch: FetchAnnotations;
  /** What the last fresh read of `reference` returned, as the annotations of sheet `sheetId`. */
  recall: (reference: FileReference, sheetId: string) => OrnateFileAnnotation[] | undefined;
};

const fileKey = ({ space, externalId }: FileReference) => `${space}:${externalId}`;

/**
 * Keeps the annotations each file was last read with, so the changes on the sheets can be worked
 * out again after edits without asking CDF again. Sources share one store: a sheet that gets a
 * new document version is then compared against what the version's read found.
 */
export function createAnnotationStore(fetchAnnotations: FetchAnnotations): AnnotationStore {
  const files = new Map<string, { sheetId: string; annotations: OrnateFileAnnotation[] }>();
  return {
    fetch: async (config, options) => {
      const annotations = await fetchAnnotations(config, options);
      if (options.fresh && !options.signal?.aborted && config.fileReference) {
        files.set(fileKey(config.fileReference), { sheetId: config.id, annotations });
      }
      return annotations;
    },
    recall: (reference, sheetId) => {
      const found = files.get(fileKey(reference));
      return found?.annotations.map((annotation) => ({
        ...annotation,
        id: `${sheetId}-${canonicalDiagramAnnotationId(annotation.id, found.sheetId)}`,
      }));
    },
  };
}
