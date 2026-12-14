import type Konva from "konva";

import type { OrnateExport, OrnateShapeObject } from "./ornate";
import type { OrnateShapeConfig } from "./shapes";

/**
 * Drawing tools put shapes drawn on a document into a wrapper Group. The wrapper has its own id
 * (`drawings-<fileId>`) and points at the document with `wrapsFileId`. Older saves gave the
 * wrapper the document's id, which made undo and the DMS save mix the two up.
 */
const WRAPPER_PREFIX = "drawings-";

export const drawingWrapperId = (fileId: string): string => `${WRAPPER_PREFIX}${fileId}`;

/** The document id a wrapper Group belongs to (the key of `ornate.groups`). */
export function drawingWrapperKey(node: Konva.Node): string | undefined {
  const wraps = node.attrs?.wrapsFileId;
  if (wraps !== undefined && wraps !== null && wraps !== "") return String(wraps);
  const id = node.id();
  return id ? String(id) : undefined;
}

type Attrs = OrnateShapeConfig & {
  wrapsFileId?: string;
};

/**
 * Rewrite legacy wrapper Groups (same id as their document, or whose children point at their
 * own id through `groupId`) to the current form.
 *
 * Copy-on-write: `data` is never mutated (it may be deep-frozen Recoil state); only objects on a
 * path to a changed wrapper are copied, everything else is shared. Returns `data` itself when
 * nothing needed migrating.
 *
 * `knownFileIds` are documents already on the canvas: a blueprint loads documents first and
 * imports everything else in later batches, so a wrapper can arrive without its document.
 */
export function migrateLegacyDrawingWrappers(
  data: OrnateExport,
  knownFileIds: Iterable<string> = []
): OrnateExport {
  const fileIds = new Set<string>(knownFileIds);
  const collect = (obj: OrnateShapeObject) => {
    const attrs = obj.attrs as Attrs;
    if (attrs?.type === "FILE_URL" && attrs.id != null) fileIds.add(String(attrs.id));
    (obj.children ?? []).forEach(collect);
  };
  data.forEach(collect);

  const visit = (obj: OrnateShapeObject): OrnateShapeObject => {
    const attrs = obj.attrs as Attrs;
    let next = obj;
    if (attrs?.type === "GROUP" && attrs.wrapsFileId === undefined && attrs.id != null) {
      const id = String(attrs.id);
      const wrapsChildren = (obj.children ?? []).some(
        (c) => String((c.attrs as Attrs)?.groupId ?? "") === id
      );
      if (fileIds.has(id) || wrapsChildren) {
        next = {
          ...obj,
          attrs: { ...obj.attrs, wrapsFileId: id, id: drawingWrapperId(id) },
        } as OrnateShapeObject;
      }
    }
    if (next.children?.length) {
      const children = next.children.map(visit);
      if (children.some((c, i) => c !== next.children?.[i])) next = { ...next, children };
    }
    return next;
  };
  const migrated = data.map(visit);
  return migrated.some((o, i) => o !== data[i]) ? (migrated as OrnateExport) : data;
}
