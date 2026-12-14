import type { Shape } from "konva/lib/Shape";

import {
  TEXT_RICH_HTML_ATTR,
  plainTextFromRichHtmlFragment,
} from "@/ornate/tools/text-tool/textRichHtml";

const ORNATE_TYPE_LABEL: Record<string, string> = {
  RECT: "Rectangle",
  CIRCLE: "Circle",
  LINE: "Line",
  TEXT: "Text",
  GROUP: "Group",
  PATH: "Path",
  IMAGE: "Image",
  FILE_URL: "Document",
};

const KONVA_CLASS_LABEL: Record<string, string> = {
  Rect: "Rectangle",
  Circle: "Circle",
  Line: "Line",
  Text: "Text",
  Path: "Path",
  Group: "Group",
  Image: "Image",
};

function collapseWhitespace(s: string): string {
  return s.trim().replace(/\s+/g, " ");
}

function truncate(s: string, max: number): string {
  const t = collapseWhitespace(s);
  if (!t) return "";
  return t.length > max ? `${t.slice(0, max - 1)}…` : t;
}

/**
 * Label for generic (non-asset, non-timeseries) shapes in the Data navigator.
 * Prefers text content for TEXT; otherwise a friendly type name.
 */
export function getGenericNavigatorShapeLabel(shape: Shape): string {
  const attrs = shape.attrs as Record<string, unknown>;
  const type = attrs?.type != null ? String(attrs.type) : "";

  const isTextShape = type === "TEXT" || attrs?.name === "text";
  if (isTextShape) {
    const rawText = attrs.text;
    if (typeof rawText === "string") {
      const fromPlain = truncate(rawText, 48);
      if (fromPlain) return fromPlain;
    }
    const rich = attrs[TEXT_RICH_HTML_ATTR];
    if (typeof rich === "string" && rich.trim()) {
      const fromRich = truncate(plainTextFromRichHtmlFragment(rich), 48);
      if (fromRich) return fromRich;
    }
    return ORNATE_TYPE_LABEL.TEXT;
  }

  if (type && ORNATE_TYPE_LABEL[type]) {
    return ORNATE_TYPE_LABEL[type];
  }

  const cls = typeof shape.getClassName === "function" ? shape.getClassName() : "";
  if (cls && KONVA_CLASS_LABEL[cls]) {
    return KONVA_CLASS_LABEL[cls];
  }

  if (type) {
    return type.length <= 20 ? type : `${type.slice(0, 19)}…`;
  }

  return "Shape";
}
