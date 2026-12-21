import type Konva from "konva";

import type { OrnateFileURLConfig } from "./shapes/file-url/file-url";

/** A document that is one page of a split. */
export function isSplitPage(node: Konva.Node): boolean {
  return node.attrs.type === "FILE_URL" && node.attrs.splitPage === true;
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
