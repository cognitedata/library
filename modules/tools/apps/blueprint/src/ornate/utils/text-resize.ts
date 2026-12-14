import type Konva from "konva";

const CORNER_ANCHORS = new Set(["top-left", "top-right", "bottom-left", "bottom-right"]);
const MIN_TEXT_WIDTH = 10;

/** The font size a text shows on the canvas (older text may still carry a resize scale). */
export function effectiveFontSize(node: Konva.Node): number {
  const fontSize = Number(node.attrs.fontSize) || 12;
  const scale = Math.abs(Number(node.attrs.scaleY ?? 1)) || 1;
  return Math.round(fontSize * scale);
}

/** Smallest font size a text can be resized to (matches the font size input's minimum). */
export const MIN_TEXT_FONT_SIZE = 8;

function hasExplicitWidth(node: Konva.Node): boolean {
  const width = Number(node.attrs.width);
  return Number.isFinite(width) && width > 0;
}

/** Frame, border and linked-outline room around the wrap width on each side (0 for plain text). */
function framePadding(node: Konva.Text): number {
  return Math.max(0, (node.getSelfRect().width - node.width()) / 2);
}

/**
 * Fold a transformer resize into the text's own attributes, so text never keeps a scale:
 * a corner handle scales the font (and wrap width), a side handle changes only the wrap width.
 * A top/bottom handle can't change a text's height (it follows the content), so it is undone.
 * Text is never mirrored and the font never drops below MIN_TEXT_FONT_SIZE.
 *
 * Corner resizes follow the horizontal scale: the width doesn't change when the text re-wraps,
 * whereas the height does, which would otherwise make the font shrink frame after frame.
 */
export function applyTextResize(node: Konva.Text, anchor: string | null | undefined): void {
  const sx = node.scaleX();
  const sy = node.scaleY();
  if (sx === 1 && sy === 1) return;
  // The transformer scales the whole box, frame included, but only the wrap width can change.
  const boxWidth = node.getSelfRect().width;
  if (anchor && CORNER_ANCHORS.has(anchor)) {
    const fontSize = node.fontSize();
    const factor = Math.max(Math.abs(sx) || 1, MIN_TEXT_FONT_SIZE / fontSize);
    const attrs: Record<string, number> = {
      fontSize: fontSize * factor,
      scaleX: 1,
      scaleY: 1,
    };
    node.setAttrs(attrs);
    if (hasExplicitWidth(node)) {
      node.width(Math.max(MIN_TEXT_WIDTH, boxWidth * factor - 2 * framePadding(node)));
    }
    return;
  }
  if (anchor === "middle-left" || anchor === "middle-right") {
    node.setAttrs({ scaleX: 1, scaleY: 1 });
    node.width(Math.max(MIN_TEXT_WIDTH, boxWidth * Math.abs(sx) - 2 * framePadding(node)));
    return;
  }
  node.setAttrs({ scaleX: 1, scaleY: 1 });
}

/**
 * Round a text's font size to a whole number once a resize ends. A fixed wrap width is adjusted
 * by the same ratio so the rounding can't make the text wrap differently.
 */
export function roundTextFontSize(node: Konva.Text): void {
  const fontSize = node.fontSize();
  const rounded = Math.max(MIN_TEXT_FONT_SIZE, Math.round(fontSize));
  if (rounded === fontSize) return;
  if (hasExplicitWidth(node)) {
    node.setAttrs({ fontSize: rounded, width: node.width() * (rounded / fontSize) });
  } else {
    node.fontSize(rounded);
  }
}

/** Bake any leftover scale into font size and width (older text, before changing its size). */
export function bakeTextScale(node: Konva.Node): void {
  const sx = Number(node.attrs.scaleX ?? 1) || 1;
  const sy = Number(node.attrs.scaleY ?? 1) || 1;
  if (Math.abs(sx) === 1 && Math.abs(sy) === 1) return;
  const width = Number(node.attrs.width);
  node.setAttrs({
    fontSize: Math.max(1, Math.round((Number(node.attrs.fontSize) || 12) * Math.abs(sy))),
    ...(Number.isFinite(width) && width > 0 ? { width: width * Math.abs(sx) } : {}),
    scaleX: Math.sign(sx),
    scaleY: Math.sign(sy),
  });
}

/**
 * Font size for new text: about `basePx` on screen at the current zoom. Only a minimum applies,
 * to keep it legible; there is no upper limit so it follows the size the user picked.
 */
export function textSizeForZoom(basePx: number, stageScale: number): number {
  const scale = stageScale > 0 ? stageScale : 1;
  return Math.max(MIN_TEXT_FONT_SIZE, Math.round(basePx / scale));
}
