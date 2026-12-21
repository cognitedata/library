import type Konva from "konva";

/**
 * Drawing tools put shapes drawn on a document into a wrapper Group. The wrapper has its own id
 * (`drawings-<fileId>`) and points at the document with `wrapsFileId`.
 */
const WRAPPER_PREFIX = "drawings-";

export const drawingWrapperId = (fileId: string): string => `${WRAPPER_PREFIX}${fileId}`;

/** The document id a wrapper Group belongs to (the key of `ornate.groups`). */
export function drawingWrapperKey(node: Konva.Node): string | undefined {
  const wraps = node.attrs?.wrapsFileId;
  return wraps !== undefined && wraps !== null && wraps !== "" ? String(wraps) : undefined;
}
