import type { CogniteOrnate } from "@/ornate/ornate";
import { FileURL, type OrnateFileURLConfig } from "@/ornate/shapes/file-url/file-url";
import { createLogger } from "@/utils/logger";
import Konva from "konva";

import type { UpdateRect, UpdateRowKind } from "./types";

const log = createLogger("review-overlay");

/**
 * The layer the highlights and the "after" pages are drawn on. It is added to the stage but not to
 * `ornate.layers`, so nothing on it is exported, saved or recorded in the undo history, and every
 * node on it is also marked `preventSerialize`.
 */
export const REVIEW_OVERLAY_LAYER_NAME = "updatesReviewOverlay";
const BOX_NAME = "updates-review-box";
const LABEL_NAME = "updates-review-label";
const AFTER_PAGE_PREFIX = "updates-review-after-";

export type OverlayBox = {
  rowId: string;
  kind: UpdateRowKind;
  rect: UpdateRect;
  /** A moved annotation has two boxes: where it is now (faint) and where it will go. */
  role: "current" | "target";
  /** Asset changed: the label over the box. */
  label?: string;
  /** The change can't be accepted: its box is drawn dimmed. */
  blocked?: boolean;
};

/** A sheet that shows the new version of its document while "After" is on. */
export type AfterPage = {
  sheetId: string;
  /** The sheet's attributes with the new document's `fileReference`, `fileId` and `fileName`. */
  config: Partial<OrnateFileURLConfig>;
};

export type OverlayClick = { rowId: string; clientX: number; clientY: number };

export type ReviewOverlay = {
  /** Replaces every box on the sheets. */
  setBoxes: (boxes: readonly OverlayBox[]) => void;
  /** Emphasises the boxes of one change (the hovered or selected row). */
  setHighlight: (rowId: string | undefined) => void;
  /** Shows the new page over each of these sheets, and no other. */
  setAfterPages: (pages: readonly AfterPage[]) => void;
  /** Removes everything and takes the layer off the stage. */
  clear: () => void;
};

const COLORS: Record<UpdateRowKind, { stroke: string; fill: string }> = {
  added: { stroke: "#16a34a", fill: "rgba(22, 163, 74, 0.12)" },
  removed: { stroke: "#dc2626", fill: "rgba(220, 38, 38, 0.12)" },
  assetChanged: { stroke: "#d97706", fill: "rgba(217, 119, 6, 0.14)" },
  moved: { stroke: "#2563eb", fill: "rgba(37, 99, 235, 0.12)" },
  version: { stroke: "#2563eb", fill: "rgba(37, 99, 235, 0.08)" },
};

const CLICK_SLOP_PX = 4;

function containsPoint(rect: UpdateRect, point: { x: number; y: number }, margin: number) {
  return (
    point.x >= rect.x - margin &&
    point.x <= rect.x + rect.width + margin &&
    point.y >= rect.y - margin &&
    point.y <= rect.y + rect.height + margin
  );
}

/** What an "after" page takes from the sheet it covers, so it moves and scales with it. */
const AFTER_PAGE_PLACEMENT = ["x", "y", "width", "height", "scaleX", "scaleY", "rotation"] as const;

/**
 * Draws the review highlights over the sheets while the Updates tab is open. Clicks on a box are
 * found by position (the nodes don't listen). A press on a box belongs to the review: it selects
 * the box's row and opens its popover, and starts no selection or marquee on what is under it.
 * That is for the Select tool only: the Hand and drawing tools work over a box as usual, as does
 * everything else (panning, selecting).
 */
export function createReviewOverlay(
  ornate: CogniteOrnate,
  onBoxClick: (click: OverlayClick) => void
): ReviewOverlay {
  const { stage } = ornate;
  let layer: Konva.Layer | undefined;
  let boxes: readonly OverlayBox[] = [];
  let highlighted: string | undefined;
  /** The drawn nodes of each row, so a highlight change redraws only the rows it touches. */
  const rowNodes = new Map<string, { box: OverlayBox; rect: Konva.Rect }[]>();
  const afterShapes = new Map<string, FileURL>();
  let pressed: { x: number; y: number } | undefined;
  let removeGuard: (() => void) | undefined;

  /** Only the Select tool reviews clicks; Hand pans and the drawing tools draw over a box. */
  const reviewsClicks = (): boolean => ornate.activeTool?.name === "SELECT";

  const ensureLayer = (): Konva.Layer => {
    if (layer) return layer;
    layer = new Konva.Layer({ name: REVIEW_OVERLAY_LAYER_NAME, listening: false });
    stage.add(layer);
    stage.on("mousedown.updatesReview", (event: Konva.KonvaEventObject<MouseEvent>) => {
      pressed =
        event.evt.button === 0 && reviewsClicks()
          ? { x: event.evt.clientX, y: event.evt.clientY }
          : undefined;
    });
    stage.on("mouseup.updatesReview", (event: Konva.KonvaEventObject<MouseEvent>) => {
      const start = pressed;
      pressed = undefined;
      if (!start || event.evt.button !== 0) return;
      if (Math.hypot(event.evt.clientX - start.x, event.evt.clientY - start.y) > CLICK_SLOP_PX)
        return;
      const hit = boxAt(stage.getPointerPosition());
      if (hit)
        onBoxClick({ rowId: hit.rowId, clientX: event.evt.clientX, clientY: event.evt.clientY });
    });
    stage.on("scaleXChange.updatesReview", layoutLabels);
    removeGuard = ornate.interactionHandler.addPressGuard(
      (event) =>
        event.evt.button === 0 && reviewsClicks() && boxAt(stage.getPointerPosition()) !== undefined
    );
    return layer;
  };

  /** The smallest box under a pointer position (stage pixels). */
  const boxAt = (pointer: { x: number; y: number } | null | undefined): OverlayBox | undefined => {
    if (!pointer) return undefined;
    const point = stage.getAbsoluteTransform().copy().invert().point(pointer);
    const margin = 2 / (stage.scaleX() || 1);
    let best: OverlayBox | undefined;
    for (const box of boxes) {
      if (!containsPoint(box.rect, point, margin)) continue;
      if (!best || box.rect.width * box.rect.height < best.rect.width * best.rect.height) {
        best = box;
      }
    }
    return best;
  };

  /** Labels keep their size on screen however far the stage is zoomed. */
  function layoutLabels(): void {
    const scale = stage.scaleX() || 1;
    for (const label of layer?.find(`.${LABEL_NAME}`) ?? []) {
      label.scale({ x: 1 / scale, y: 1 / scale });
      label.y(Number(label.getAttr("boxY")) - label.height() / scale - 2 / scale);
    }
    layer?.batchDraw();
  }

  const boxLook = (box: OverlayBox, emphasised: boolean) => {
    const colors = COLORS[box.kind];
    return {
      fill: emphasised ? colors.fill.replace(/[\d.]+\)$/, "0.3)") : colors.fill,
      strokeWidth: emphasised ? 3 : 1.5,
    };
  };

  const drawBoxes = (): void => {
    const target = ensureLayer();
    for (const node of target.find(`.${BOX_NAME}, .${LABEL_NAME}`)) node.destroy();
    rowNodes.clear();
    for (const box of boxes) {
      const colors = COLORS[box.kind];
      const faint = box.role === "current" || box.blocked;
      const rect = new Konva.Rect({
        name: BOX_NAME,
        ...box.rect,
        ...boxLook(box, box.rowId === highlighted),
        stroke: colors.stroke,
        strokeScaleEnabled: false,
        dash: box.kind === "added" ? [8, 4] : undefined,
        opacity: faint ? 0.35 : 1,
        listening: false,
        preventSerialize: true,
      });
      target.add(rect);
      rowNodes.set(box.rowId, [...(rowNodes.get(box.rowId) ?? []), { box, rect }]);
      if (box.label) {
        target.add(
          new Konva.Text({
            name: LABEL_NAME,
            x: box.rect.x,
            y: box.rect.y,
            boxY: box.rect.y,
            text: box.label,
            fontSize: 12,
            fontStyle: "bold",
            fill: colors.stroke,
            padding: 2,
            listening: false,
            preventSerialize: true,
          })
        );
      }
    }
    layoutLabels();
  };

  /** Restyles the boxes of two rows: the one that lost the emphasis and the one that got it. */
  const restyleRows = (...rowIds: (string | undefined)[]): void => {
    for (const rowId of new Set(rowIds)) {
      if (rowId === undefined) continue;
      for (const { box, rect } of rowNodes.get(rowId) ?? []) {
        rect.setAttrs(boxLook(box, rowId === highlighted));
      }
    }
    layer?.batchDraw();
  };

  const showAfterPage = (page: AfterPage): void => {
    const target = ensureLayer();
    const merge = ornate.getFileUrlExplodeMerge();
    if (!merge?.getURLFunc) return;
    const shape = new FileURL({
      ...page.config,
      getURLFunc: merge.getURLFunc,
      id: `${AFTER_PAGE_PREFIX}${page.sheetId}`,
      draggable: false,
      listening: false,
      preventSerialize: true,
      loadAnnotations: false,
      skipAnnotationsOnLoad: true,
    });
    afterShapes.set(page.sheetId, shape);
    target.add(shape.shape);
    shape.shape.moveToBottom();
    target.batchDraw();
  };

  /** The sheet moved or was resized: its "after" page follows. */
  const placeAfterPage = (shape: FileURL, page: AfterPage): void => {
    const placement: Record<string, unknown> = {};
    for (const attr of AFTER_PAGE_PLACEMENT) {
      const value: unknown = page.config[attr];
      if (value !== undefined) placement[attr] = value;
    }
    shape.shape.setAttrs(placement);
  };

  const removeAfterPage = (sheetId: string): void => {
    const shape = afterShapes.get(sheetId);
    afterShapes.delete(sheetId);
    try {
      shape?.shape.destroy();
    } catch (error) {
      log.warn("Removing an after page failed", error);
    }
  };

  return {
    setBoxes: (next) => {
      boxes = next;
      drawBoxes();
    },
    setHighlight: (rowId) => {
      if (rowId === highlighted) return;
      const previous = highlighted;
      highlighted = rowId;
      if (layer) restyleRows(previous, rowId);
    },
    setAfterPages: (pages) => {
      const wanted = new Set(pages.map((page) => page.sheetId));
      for (const sheetId of [...afterShapes.keys()]) {
        if (!wanted.has(sheetId)) removeAfterPage(sheetId);
      }
      for (const page of pages) {
        const shown = afterShapes.get(page.sheetId);
        if (!shown) showAfterPage(page);
        else placeAfterPage(shown, page);
      }
      layer?.batchDraw();
    },
    clear: () => {
      for (const sheetId of [...afterShapes.keys()]) removeAfterPage(sheetId);
      boxes = [];
      rowNodes.clear();
      highlighted = undefined;
      pressed = undefined;
      removeGuard?.();
      removeGuard = undefined;
      if (!layer) return;
      stage.off(".updatesReview");
      layer.destroy();
      layer = undefined;
      stage.batchDraw();
    },
  };
}
