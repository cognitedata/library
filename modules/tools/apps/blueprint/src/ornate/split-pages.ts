import type Konva from "konva";

import type { OrnateFileURLConfig } from "./shapes/file-url/file-url";

function fileKey(attrs: Record<string, unknown>): string | undefined {
  const ref = attrs.fileReference as { space?: string; externalId?: string } | undefined;
  if (ref?.externalId) return `${ref.space ?? ""}:${ref.externalId}`;
  if (attrs.fileId !== undefined && attrs.fileId !== null) return `id:${String(attrs.fileId)}`;
  return undefined;
}

/**
 * A document that is one page of a split. Older splits (before `splitPage` existed) are
 * recognised without rewriting them: the same file on the canvas several times, pinned to
 * different pages. (Every loaded document has a `pageNumber`, so that alone says nothing.)
 */
export function isSplitPage(node: Konva.Node): boolean {
  const a = node.attrs;
  if (a.type !== "FILE_URL") return false;
  if (a.splitPage === true) return true;
  const key = fileKey(a);
  const parent = node.getParent();
  if (!key || !parent) return false;
  const pages = new Set<number>();
  for (const sibling of parent.getChildren()) {
    const s = sibling.attrs;
    if (s.type !== "FILE_URL" || fileKey(s) !== key) continue;
    pages.add(Number(s.pageNumber ?? s.PDFCurrentPage ?? 1));
  }
  return pages.size > 1;
}

/**
 * A document's saved attrs, without the runtime hooks a session-added document carries
 * (`onLoadListeners` zooms to the document and saves; `onErrorListeners` destroys it).
 */
export function savedDocumentAttrs(
  attrs: Record<string, unknown>
): OrnateFileURLConfig & Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(attrs)) {
    if (typeof value === "function") continue;
    if (Array.isArray(value) && value.some((v) => typeof v === "function")) continue;
    out[key] = value;
  }
  return out as OrnateFileURLConfig & Record<string, unknown>;
}
