import Konva from "konva";
import { useEffect, useRef } from "react";
import type { RefObject } from "react";

import type { CogniteOrnate, Tool } from "@/ornate";
import { type ActionAvailability, getActionAvailability } from "@/ornate/actions/availability";
import {
  executeArrange,
  executeCopy,
  executeCut,
  executeNudge,
  executePaste,
  executeSelectAll,
} from "@/ornate/actions/execute";
import { LOCKED_REASON, reportFrozenSelection } from "@/ornate/lock/frozen";
import {
  type ShortcutId,
  getFocusedNativeSelectSurface,
  getNativeSelectionSurface,
  isTextlessPopupTarget,
  isTypingTarget,
  matchNudge,
  matchShortcut,
} from "@/ornate/shortcuts/registry";

import { startTextEdit } from "@/ornate/tools/select-tool/select-tool";
import { isBlockingSurfaceOpen } from "@/utils/blocking-surfaces";
import { shortcutDebugLog } from "@/utils/debug-shortcuts";
import type { DeleteCanvasShapesOptions } from "./useDeleteCanvasShapes";

type DrawingTool = Tool & {
  isDrawing?: boolean;
  cancelDrawing?: () => void;
  /** Path tool: Enter finishes the path. */
  finishDrawing?: () => void;
};

export type CanvasShortcutsOptions = {
  ornateViewerRef: RefObject<CogniteOrnate | undefined>;
  /** Attach the listener only once the canvas exists. */
  isReady: boolean;
  canDelete: boolean;
  deleteShapes: (nodes: Konva.Node[], options?: DeleteCanvasShapesOptions) => void;
};

function describeElement(el: EventTarget | null): string {
  const node = el as HTMLElement | null;
  if (!node || typeof node.tagName !== "string") return "unknown";
  const role = node.getAttribute?.("role");
  return `${node.tagName.toLowerCase()}${node.id ? `#${node.id}` : ""}${role ? `[role=${role}]` : ""}`;
}

/** A switch or checkbox: it takes focus when clicked but has no text for undo to act on. */
function isToggleInput(target: EventTarget | null): boolean {
  const el = target as HTMLInputElement | null;
  if (!el || typeof el.tagName !== "string" || el.tagName.toLowerCase() !== "input") return false;
  return el.type === "checkbox" || el.type === "radio";
}

/** Why a key must be left alone because of where it was typed, or null. */
export function getTargetBlocker(
  e: Pick<KeyboardEvent, "target"> & Partial<KeyboardEvent>
): string | null {
  // Only the event target counts: a dialog that is merely mounted elsewhere on the page (the
  // closed Cogs drawers keep `aria-modal` in the DOM) must not block the canvas.
  if (!isTypingTarget(e.target)) return null;
  // Undo/redo still reach the blueprint from a just-clicked switch (e.g. "Show unit on tag");
  // every other key there stays with the switch.
  const id = typeof e.key === "string" ? matchShortcut(e as KeyboardEvent) : undefined;
  if ((id === "undo" || id === "redo") && isToggleInput(e.target)) return null;
  return `typing target: ${describeElement(e.target)}`;
}

/**
 * A modal, drawer or page overlay is open: the canvas is behind it, so its shortcuts are off unless
 * the key comes from the canvas itself.
 */
export function getSurfaceBlocker(
  e: Pick<KeyboardEvent, "target">,
  ornate: CogniteOrnate
): string | null {
  if (!isBlockingSurfaceOpen()) return null;
  const container = ornate.stage?.container();
  if (container && e.target instanceof Node && container.contains(e.target)) return null;
  return "blocking surface open";
}

/** A drag, transform or drawing is in progress: shortcuts must not interfere. */
export function getGestureBlocker(ornate: CogniteOrnate): string | null {
  if (Konva.isDragging()) return "gesture in progress: drag";
  if (ornate.transformer.isTransforming()) return "gesture in progress: transform";
  const tool = ornate.activeTool as DrawingTool | undefined;
  return tool?.isDrawing === true ? "gesture in progress: drawing" : null;
}

/** The single answer to "should this key be ignored, and why?" (null = handle it). */
export function getShortcutBlocker(
  e: Pick<KeyboardEvent, "target" | "defaultPrevented">,
  ornate: CogniteOrnate | undefined
): string | null {
  if (!ornate) return "canvas not ready";
  if (e.defaultPrevented) return "already handled";
  return getTargetBlocker(e) ?? getSurfaceBlocker(e, ornate) ?? getGestureBlocker(ornate);
}

function debugLog(e: KeyboardEvent, outcome: string): void {
  const mods = `${e.metaKey ? "meta+" : ""}${e.ctrlKey ? "ctrl+" : ""}${e.shiftKey ? "shift+" : ""}${e.altKey ? "alt+" : ""}`;
  shortcutDebugLog(`${mods}${e.key}: ${outcome}`);
}

/**
 * All canvas keyboard shortcuts. One document-level listener that:
 * - ignores keys while typing (inputs, textareas, contenteditable, the text tool) or from inside
 *   an open menu / dialog (judged by the event target, never by a dialog mounted elsewhere),
 * - ignores keys while a blocking surface (modal, drawer, overlay) is open, unless they come from
 *   the canvas,
 * - ignores keys mid-gesture (drag, transform, drawing), except Esc which cancels a drawing,
 * - only calls `preventDefault` for keys it actually handles,
 * - asks `getActionAvailability` (the same predicate the menus use) before acting.
 */
export function useCanvasShortcuts(options: CanvasShortcutsOptions): void {
  const optionsRef = useRef(options);
  optionsRef.current = options;
  const { isReady } = options;

  useEffect(() => {
    if (!isReady) return undefined;

    const onKeyDown = (e: KeyboardEvent) => {
      const { ornateViewerRef, canDelete, deleteShapes } = optionsRef.current;
      const ornate = ornateViewerRef.current;
      if (!ornate || e.defaultPrevented) return;
      const targetBlocker = getTargetBlocker(e);
      if (targetBlocker) {
        // Menus and listboxes have no text to select: Cmd/Ctrl+A there must not fall through
        // and select (and grey out) the whole page. Dialogs, fields and cards keep their own.
        if (isTextlessPopupTarget(e.target) && matchShortcut(e) === "selectAll") {
          e.preventDefault();
        }
        debugLog(e, `ignored (${targetBlocker})`);
        return;
      }
      const surfaceBlocker = getSurfaceBlocker(e, ornate);
      if (surfaceBlocker) {
        debugLog(e, `ignored (${surfaceBlocker})`);
        return;
      }

      // Text in a card belongs to the browser: copy, cut, paste and select-all must not act on
      // the blueprint's shapes there (Cmd/Ctrl+A selects just that card's text instead). Text
      // still selected in a card does not count once the key comes from the blueprint itself.
      const nativeShortcut = matchShortcut(e);
      if (
        nativeShortcut === "copy" ||
        nativeShortcut === "cut" ||
        nativeShortcut === "paste" ||
        nativeShortcut === "selectAll"
      ) {
        const fromBlueprint =
          e.target instanceof Node && ornate.stage.container().contains(e.target);
        const surface =
          getFocusedNativeSelectSurface(e.target) ??
          (fromBlueprint ? null : getNativeSelectionSurface());
        if (surface) {
          if (nativeShortcut === "selectAll") {
            window.getSelection()?.selectAllChildren(surface);
            e.preventDefault();
            debugLog(e, "select all text in card");
          } else {
            debugLog(e, "left to the browser (text in a card)");
          }
          return;
        }
      }

      const selected = ornate.transformer.nodes();
      const ctx = { canDelete };
      const handled = () => {
        e.preventDefault();
        debugLog(e, "handled");
      };
      // A key blocked by a lock says why, once per press (holding a key repeats it).
      const reportIfLocked = (availability: ActionAvailability) => {
        if (!availability.enabled && availability.reason === LOCKED_REASON && !e.repeat) {
          reportFrozenSelection(ornate, selected);
        }
      };

      // Esc first: it also cancels a drawing in progress.
      const drawingTool = ornate.activeTool as DrawingTool | undefined;
      if (e.key === "Escape" && !e.metaKey && !e.ctrlKey && !e.altKey) {
        if (drawingTool?.isDrawing && drawingTool.cancelDrawing) {
          drawingTool.cancelDrawing();
          handled();
        } else if (selected.length > 0) {
          ornate.transformer.setSelectedNodes([]);
          handled();
        }
        return;
      }

      if (
        e.key === "Enter" &&
        !e.metaKey &&
        !e.ctrlKey &&
        !e.altKey &&
        drawingTool?.isDrawing &&
        drawingTool.finishDrawing
      ) {
        drawingTool.finishDrawing();
        handled();
        return;
      }

      const gestureBlocker = getGestureBlocker(ornate);
      if (gestureBlocker) {
        // Never let Cmd/Ctrl+A fall through to the browser and select the whole page.
        if (matchShortcut(e) === "selectAll") e.preventDefault();
        debugLog(e, `ignored (${gestureBlocker})`);
        return;
      }

      // Enter on one selected text edits it. Any other key typed on a selected text does nothing.
      if (
        e.key === "Enter" &&
        !e.metaKey &&
        !e.ctrlKey &&
        !e.altKey &&
        !e.shiftKey &&
        !e.repeat &&
        selected.length === 1 &&
        startTextEdit(ornate, selected[0])
      ) {
        handled();
        return;
      }

      const nudge = matchNudge(e);
      if (nudge) {
        if (selected.length === 0) return;
        const availability = getActionAvailability(ornate, selected, "nudge", ctx);
        // Arrow keys on a locked/view-only selection do nothing (and must not scroll either).
        handled();
        if (availability.enabled) executeNudge(ornate, selected, nudge.dx, nudge.dy);
        else reportIfLocked(availability);
        return;
      }

      const id: ShortcutId | undefined = matchShortcut(e);
      if (!id) {
        debugLog(e, "no shortcut for this key");
        return;
      }
      if (e.repeat && id !== "undo" && id !== "redo") return;

      switch (id) {
        case "undo":
          if (ornate.history.canUndo) {
            debugLog(e, `undo "${ornate.history.getState().undoLabel ?? ""}"`);
            ornate.history.undo();
            handled();
          } else {
            debugLog(e, "nothing to undo");
          }
          return;
        case "redo":
          if (ornate.history.canRedo) {
            debugLog(e, `redo "${ornate.history.getState().redoLabel ?? ""}"`);
            ornate.history.redo();
            handled();
          } else {
            debugLog(e, "nothing to redo");
          }
          return;
        case "copy":
          if (getActionAvailability(ornate, selected, "copy", ctx).enabled) {
            executeCopy(ornate, selected);
            handled();
          }
          return;
        case "cut": {
          const availability = getActionAvailability(ornate, selected, "cut", ctx);
          if (!availability.enabled) {
            reportIfLocked(availability);
            return;
          }
          executeCut(ornate, selected, deleteShapes);
          handled();
          return;
        }
        case "paste":
          if (getActionAvailability(ornate, selected, "paste", ctx).enabled) {
            executePaste(ornate);
            handled();
          }
          return;
        case "delete": {
          if (selected.length === 0) return;
          const availability = getActionAvailability(ornate, selected, "delete", ctx);
          if (availability.enabled) deleteShapes(selected);
          else reportIfLocked(availability);
          handled();
          return;
        }
        case "selectAll":
          // Outside text fields and dialogs, select-all is the canvas's: even with nothing to
          // select, the browser must not select (and grey out) the whole page.
          executeSelectAll(ornate);
          handled();
          return;
        case "recenter":
          ornate.zoomToFitContent();
          handled();
          return;
        case "forward":
        case "backward":
        case "front":
        case "back": {
          // Only intercepted with a selection, so Cmd+[ keeps working as browser Back otherwise.
          if (selected.length === 0 || ornate.readOnly) return;
          const availability = getActionAvailability(ornate, selected, id, ctx);
          if (availability.enabled) executeArrange(ornate, selected, id);
          else reportIfLocked(availability);
          handled();
          return;
        }
      }
    };

    // Capture phase on purpose: the page wrapper stops keydown propagation for its React
    // children, which would otherwise starve a bubble-phase document listener once the canvas
    // has focus.
    document.addEventListener("keydown", onKeyDown, true);
    return () => document.removeEventListener("keydown", onKeyDown, true);
  }, [isReady]);
}
