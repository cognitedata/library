import type Konva from "konva";
import { SELECTION_WASH_ATTR } from "../../runtime-attrs";

export const DEFAULT_TEXT_FRAME = {
  textBackground: "transparent",
  textBorder: "transparent",
  textBorderWidth: 3,
};

export function savedFrameValue(key: string, value: string | number | undefined) {
  return key in DEFAULT_TEXT_FRAME &&
    value === DEFAULT_TEXT_FRAME[key as keyof typeof DEFAULT_TEXT_FRAME]
    ? undefined
    : value;
}

export type FramePaint = {
  fill?: string;
  stroke?: string;
  strokeWidth?: number;
  opacity?: number;
};

// Value-driven paint belongs to the live node, never to a history snapshot or clipboard entry.
const paint = new WeakMap<Konva.Node, FramePaint>();

export function setTextFramePaint(node: Konva.Node, next?: FramePaint) {
  if (next) paint.set(node, next);
  else paint.delete(node);
}

export function textFramePaint(node: Konva.Node) {
  return paint.get(node);
}

/**
 * The wash a text paints inside its annotation box, or undefined. A rule colour on the box covers
 * it, like a rule colour covers the wash of an asset rectangle.
 */
export function textSelectionWash(node: Konva.Node): string | undefined {
  const wash = node.attrs[SELECTION_WASH_ATTR];
  if (typeof wash !== "string") return undefined;
  const ruleFill = paint.get(node)?.fill;
  return ruleFill && ruleFill !== "transparent" ? undefined : wash;
}
