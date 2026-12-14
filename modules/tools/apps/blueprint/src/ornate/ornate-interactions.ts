import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import type { Vector2d } from "konva/lib/types";
import clamp from "lodash/clamp";

import {
  allFrozen,
  buildNodeIndex,
  isFrozenDrawTarget,
  reportFrozenSelection,
  reportLockedAttempt,
} from "./lock/frozen";
import type { CogniteOrnate } from "./ornate";
import { startTextEdit } from "./tools/select-tool/select-tool";
import type { Tool } from "./tools/types";
import { WheelEventInputType, getInputTypeFromWheelEvent } from "./utils";

const RIGHT_MOUSE_BUTTON = 2;
/** Right mouse pans, so a right click only opens the menu when the pointer barely moved. */
const CONTEXT_MENU_MAX_MOVE_PX = 4;

/**
 * Tools that draw. Over the current selection they step aside (it moves / resizes / edits);
 * anywhere else a press clears the selection and draws (see routing).
 */
const DRAWING_TOOLS = new Set(["RECT", "CIRCLE", "LINE", "PATH", "TEXT"]);

/** Tools that draw with a single press-drag-release, so a missed release leaves them stuck. */
const PRESS_DRAG_DRAWING_TOOLS = new Set(["RECT", "CIRCLE", "LINE"]);

/**
 * Who owns a left-button gesture when it is not the active tool: "skip" (Konva's own drag /
 * transform handles it), "locked" (the press was on a locked document and does nothing), or
 * another tool.
 */
type GestureOwner = Tool | "skip" | "locked";

/** Fired on the stage (`stage.fire("contextmenurequest", ...)`) for a right click that did not pan. */
export const CONTEXT_MENU_REQUEST_EVENT = "contextmenurequest";
export type ContextMenuRequest = {
  clientX: number;
  clientY: number;
  target: Konva.Node | null;
};

/** Claims a left-button press for something drawn over the canvas (e.g. a review highlight). */
export type PressGuard = (e: KonvaEventObject<MouseEvent>) => boolean;

export class OrnateInteractions {
  private instance: CogniteOrnate;
  private pressGuards = new Set<PressGuard>();
  private stage: Konva.Stage;
  private _rightDown: { x: number; y: number } | null = null;
  /** Owner of the current left-button gesture when it is not the active tool. */
  private _gestureOwner: GestureOwner | null = null;
  private _wheelPanning = false;
  private _wheelPanTimeout: ReturnType<typeof setTimeout> | null = null;
  private readonly _suppressPointerDuringWheelPan = (e: Event) => {
    if (this._wheelPanning) e.stopPropagation();
  };

  constructor(instance: CogniteOrnate) {
    this.instance = instance;
    this.stage = instance.stage;

    this.stage.on("mousedown", this.onStageMouseDown);
    this.stage.on("mousemove", this.onStageMouseMove);
    this.stage.on("mouseup", this.onStageMouseUp);
    this.stage.on("wheel", this.onStageMouseWheel);
    this.stage.on("mouseover", this.onStageMouseOver);
    this.stage.on("contextmenu", this.onStageContextMenu);
    this.stage.on("mouseenter", this.onStageMouseEnter);
    this.stage.on("dblclick", this.onStageDblClick);
    window.addEventListener("mouseup", this.onWindowMouseUp);
    window.addEventListener("blur", this.abortStaleGestures);

    document.addEventListener("pointermove", this._suppressPointerDuringWheelPan, {
      capture: true,
    });
    document.addEventListener("mousemove", this._suppressPointerDuringWheelPan, {
      capture: true,
    });
  }

  /**
   * A left press a guard claims starts nothing: no selection, marquee or drawing, whatever tool is
   * active. The guard handles the click itself. Returns the function that removes the guard.
   */
  addPressGuard(guard: PressGuard): () => void {
    this.pressGuards.add(guard);
    return () => {
      this.pressGuards.delete(guard);
    };
  }

  private isPressClaimed(e: KonvaEventObject<MouseEvent>): boolean {
    for (const guard of this.pressGuards) if (guard(e)) return true;
    return false;
  }

  private onWindowMouseUp = () => {
    if (this.stage.isDragging()) {
      this.stage.stopDrag();
    }
  };

  /** True while a left-button gesture (drag, resize, press-drag drawing) is mid-flight. */
  isGestureActive(): boolean {
    const tool = this.instance.activeTool as
      | { name?: string; isDrawing?: boolean; isDragging?: boolean }
      | undefined;
    const isToolDragging =
      tool?.isDragging !== undefined ? tool.isDragging : tool?.isDrawing === true;
    return (
      this._gestureOwner !== null ||
      this._rightDown !== null ||
      this.stage.isDragging() ||
      (Konva.DD?._dragElements?.size ?? 0) > 0 ||
      this.instance.transformer?.isTransforming() === true ||
      (!!tool?.name && PRESS_DRAG_DRAWING_TOOLS.has(tool.name) && isToolDragging)
    );
  }

  /**
   * A release that happened outside the window (or while another window had focus) never reaches
   * us, which leaves Konva believing a drag / transform is still running and the tools believing
   * they are mid-drawing. In that state the keyboard shortcuts stay disabled, so we reset it
   * whenever we can prove the button is no longer down. Path drawing is click-by-click and is
   * deliberately left alone.
   */
  abortStaleGestures = () => {
    this._gestureOwner = null;
    this._rightDown = null;
    if (this.stage.isDragging()) this.stage.stopDrag();
    Konva.DD?._dragElements?.forEach((el) => {
      try {
        el.node.stopDrag();
      } catch {
        // The node may already be destroyed.
      }
    });
    Konva.DD?._dragElements?.clear();
    const transformer = this.instance.transformer;
    try {
      if (transformer?.isTransforming()) transformer.stopTransform();
      const tool = this.instance.activeTool as
        | { name?: string; isDrawing?: boolean; isDragging?: boolean; cancelDrawing?: () => void }
        | undefined;
      const isToolDragging = tool?.isDragging !== undefined ? tool.isDragging : tool?.isDrawing;
      if (tool?.name && PRESS_DRAG_DRAWING_TOOLS.has(tool.name) && isToolDragging) {
        tool.cancelDrawing?.();
      }
    } finally {
      this.instance.releaseTemporaryPan();
    }
  };

  /** Runs a tool's mouse handler; if it throws, the gesture is reset so nothing stays in progress. */
  private runToolHandler(run: () => void): void {
    let completed = false;
    try {
      run();
      completed = true;
    } finally {
      if (!completed) this.abortStaleGestures();
    }
  }

  private focusCanvas() {
    const container = this.stage.container();
    if (document.activeElement !== container) container.focus({ preventScroll: true });
  }

  destroy() {
    this.stage.off("mousedown", this.onStageMouseDown);
    this.stage.off("mousemove", this.onStageMouseMove);
    this.stage.off("mouseup", this.onStageMouseUp);
    this.stage.off("wheel", this.onStageMouseWheel);
    this.stage.off("mouseover", this.onStageMouseOver);
    this.stage.off("contextmenu", this.onStageContextMenu);
    this.stage.off("mouseenter", this.onStageMouseEnter);
    this.stage.off("dblclick", this.onStageDblClick);
    window.removeEventListener("mouseup", this.onWindowMouseUp);
    window.removeEventListener("blur", this.abortStaleGestures);

    document.removeEventListener("pointermove", this._suppressPointerDuringWheelPan, {
      capture: true,
    });
    document.removeEventListener("mousemove", this._suppressPointerDuringWheelPan, {
      capture: true,
    });
    if (this._wheelPanTimeout !== null) clearTimeout(this._wheelPanTimeout);
  }
  onStageMouseDown = (e: KonvaEventObject<MouseEvent>) => {
    // Keyboard shortcuts follow focus: pressing on the canvas takes it back from the sidebar,
    // a search box, or a menu that was used last.
    this.focusCanvas();
    if (e.evt.button === RIGHT_MOUSE_BUTTON) {
      this._rightDown = { x: e.evt.clientX, y: e.evt.clientY };
      this.stage.startDrag();
      return;
    }

    if (this.isPressClaimed(e)) {
      this._gestureOwner = "skip";
      return;
    }
    this._gestureOwner = this.routeGesture(e);
    const owner = this._gestureOwner ?? this.instance.activeTool;
    if (owner === "skip" || owner === "locked") return;
    if (owner?.onMouseDown) {
      this.runToolHandler(() => owner.onMouseDown?.(e));
    }
  };

  /**
   * With a drawing tool active, a press on the current selection (a selected shape or its resize
   * box) moves / resizes it instead of starting a new shape. Any other press drops the selection
   * right away and lets the tool draw; only the Select tool changes what is selected. A drawing
   * in progress keeps its clicks. A press that would start a shape on a locked document does
   * nothing but explain why.
   */
  private routeGesture(e: KonvaEventObject<MouseEvent>): GestureOwner | null {
    if (this.isLockedShapePress(e.target)) {
      if (this.selectionHit(e.target))
        reportFrozenSelection(this.instance, this.instance.transformer.nodes());
      else reportLockedAttempt(this.instance);
      this.setCursor("not-allowed");
      return "locked";
    }
    if (!this.isDrawingToolIdle()) return null;
    if (this.selectionHit(e.target)) return "skip";
    const transformer = this.instance.transformer;
    if (transformer && transformer.nodes().length > 0) transformer.setSelectedNodes([]);
    return null;
  }

  private isDrawingToolIdle(): boolean {
    const tool = this.instance.activeTool;
    if (!tool || !DRAWING_TOOLS.has(tool.name) || this.instance.readOnly) return false;
    return (tool as { isDrawing?: boolean }).isDrawing !== true;
  }

  /**
   * An idle drawing tool pressed on a locked sheet. Over the selection, a drawing tool would
   * move it instead, so the press counts as locked only when the whole selection is.
   */
  private isLockedShapePress(target: Konva.Node | null | undefined): boolean {
    const tool = this.instance.activeTool as
      | (Tool & { isDrawing?: boolean; isEditing?: boolean })
      | undefined;
    if (!target || !tool || !DRAWING_TOOLS.has(tool.name) || this.instance.readOnly) return false;
    // A press that ends a text edit starts nothing. A stamp is never attached to a sheet.
    if (tool.isDrawing === true || tool.isEditing === true) return false;
    const index = buildNodeIndex(this.instance);
    if (this.selectionHit(target)) return allFrozen(this.instance.transformer.nodes(), index);
    return isFrozenDrawTarget(target, index);
  }

  /** "anchor" for the transformer's handles, "node" for a selected shape or its box. */
  private selectionHit(target: Konva.Node | null | undefined): "anchor" | "node" | null {
    const transformer = this.instance.transformer;
    if (!target || !transformer) return null;
    const selected = transformer.nodes();
    if (selected.length === 0) return null;
    if (target.getParent() === transformer || target === transformer) {
      return target.name?.().includes("_anchor") ? "anchor" : "node";
    }
    const groupId = target.attrs?.groupId;
    if (typeof groupId === "string" && selected.some((n) => n.id() === groupId)) return "node";
    let node: Konva.Node | null = target;
    while (node && node !== this.stage) {
      if (selected.includes(node)) return "node";
      node = node.getParent();
    }
    return null;
  }

  onStageMouseMove = (e: KonvaEventObject<MouseEvent>) => {
    // No button held but a gesture thinks it is running: its release was lost.
    if (e.evt.buttons === 0 && this.isGestureActive()) this.abortStaleGestures();
    if (this._gestureOwner === "skip") return;
    if (this._gestureOwner === "locked") {
      this.setCursor("not-allowed");
      return;
    }
    const idleDrawingTool = this.isDrawingToolIdle();
    const hit = idleDrawingTool ? this.selectionHit(e.target) : null;
    if (hit === "anchor") {
      // Keep the resize / rotate cursor the transformer set.
    } else if (hit === "node") {
      this.setCursor("move");
    } else {
      this.setCursor(
        e.target.eventListeners.click === undefined &&
          e.target.eventListeners.dblclick === undefined
          ? this.instance.activeTool?.cursor || "default"
          : "pointer"
      );
    }

    const owner = this._gestureOwner ?? this.instance.activeTool;
    if (owner?.onMouseMove) {
      this.runToolHandler(() => owner.onMouseMove?.(e));
    }
  };

  onStageMouseUp = (e: KonvaEventObject<MouseEvent>) => {
    if (e.evt.button === RIGHT_MOUSE_BUTTON) {
      this.stage.stopDrag();
      const down = this._rightDown;
      this._rightDown = null;
      if (
        down &&
        Math.hypot(e.evt.clientX - down.x, e.evt.clientY - down.y) <= CONTEXT_MENU_MAX_MOVE_PX
      ) {
        const target = e.target === this.stage ? null : e.target;
        this.stage.fire(CONTEXT_MENU_REQUEST_EVENT, {
          clientX: e.evt.clientX,
          clientY: e.evt.clientY,
          target,
        } satisfies ContextMenuRequest);
      }
      return;
    }

    const owner = this._gestureOwner;
    this._gestureOwner = null;
    if (owner === "skip" || owner === "locked") return;
    const tool = owner ?? this.instance.activeTool;
    if (tool?.onMouseUp) {
      this.runToolHandler(() => tool.onMouseUp?.(e));
    }
  };

  onStageMouseOver = (e: KonvaEventObject<MouseEvent>) => {
    if (this.instance.activeTool?.onMouseOver) {
      this.instance.activeTool.onMouseOver(e);
    }
  };

  onStageDblClick = (e: KonvaEventObject<MouseEvent>) => {
    // Like the Select tool: a double-click on the selected text edits it, whatever tool is active.
    if (this.isDrawingToolIdle() && this.selectionHit(e.target)) {
      const selected = this.instance.transformer.nodes();
      if (selected.length === 1) startTextEdit(this.instance, selected[0]);
      return;
    }
    if (this.instance.activeTool?.onDblClick) {
      this.instance.activeTool.onDblClick(e);
    }
  };

  onStageMouseWheel = (e: KonvaEventObject<WheelEvent & { wheelDeltaY?: number }>) => {
    this._wheelPanning = true;
    if (this._wheelPanTimeout !== null) clearTimeout(this._wheelPanTimeout);
    this._wheelPanTimeout = setTimeout(() => {
      this._wheelPanning = false;
      this._wheelPanTimeout = null;
    }, 100);

    e.evt.preventDefault();
    const {
      MOUSE_WHEEL_SCALE_FACTOR,
      TOUCHPAD_PAN_DELTA_MAX,
      TOUCHPAD_PAN_FACTOR,
      TOUCHPAD_SCALE_FACTOR,
    } = this.instance.constants;
    const inputType = getInputTypeFromWheelEvent(e.evt);
    if (
      e.evt.ctrlKey ||
      inputType === WheelEventInputType.MOUSE_WHEEL ||
      inputType === WheelEventInputType.TOUCHPAD_PINCH_TO_ZOOM
    ) {
      const scaleFactor =
        inputType === WheelEventInputType.MOUSE_WHEEL
          ? MOUSE_WHEEL_SCALE_FACTOR
          : TOUCHPAD_SCALE_FACTOR;
      this.onZoom(scaleFactor * e.evt.deltaY, true);
      this.refreshDrawingPreview(e.evt);
      return;
    }

    const dx = clamp(
      TOUCHPAD_PAN_FACTOR * e.evt.deltaX,
      -TOUCHPAD_PAN_DELTA_MAX,
      TOUCHPAD_PAN_DELTA_MAX
    );
    const dy = clamp(
      TOUCHPAD_PAN_FACTOR * e.evt.deltaY,
      -TOUCHPAD_PAN_DELTA_MAX,
      TOUCHPAD_PAN_DELTA_MAX
    );

    const x = this.stage.x() - dx;
    const y = this.stage.y() - dy;

    this.stage.x(x);
    this.stage.y(y);
    this.refreshDrawingPreview(e.evt);
  };

  /** A shape being drawn follows the pointer, which moves in canvas space when the view zooms or pans. */
  private refreshDrawingPreview(evt: WheelEvent) {
    const tool = this.instance.activeTool as (Tool & { isDrawing?: boolean }) | undefined;
    if (!tool?.isDrawing || !DRAWING_TOOLS.has(tool.name)) return;
    const event: KonvaEventObject<MouseEvent> = {
      target: this.stage,
      currentTarget: this.stage,
      evt,
      cancelBubble: false,
      type: "mousemove",
      pointerId: 0,
    };
    tool.onMouseMove?.(event);
  }

  onStageContextMenu = (e: KonvaEventObject<MouseEvent>) => {
    e.evt.preventDefault();
  };

  onStageMouseEnter = () => {
    this.instance.host.style.cursor = this.instance.activeTool?.cursor || "pointer";

    if (this.stage.isDragging()) {
      this.stage.stopDrag();
    }
  };

  onZoom = (scale: number, pointer: boolean) => {
    const oldScale = this.stage.scale();
    let referencePoint = null;
    const { SCALE_MAX, SCALE_MIN, SCALE_DELTA_MAX } = this.instance.constants;
    if (pointer) {
      referencePoint = this.stage.getPointerPosition();
    } else {
      referencePoint = {
        x: this.stage.container().clientWidth / 2,
        y: this.stage.container().clientHeight / 2,
      } as Vector2d;
    }

    if (!referencePoint) {
      return;
    }

    const referencePointTo = {
      x: (referencePoint.x - this.stage.x()) / (oldScale?.x || 1),
      y: (referencePoint.y - this.stage.y()) / (oldScale?.y || 1),
    };

    // example: oldScale.x = 1, clampedScale = 0.1 => newScale.x = 1.1
    // example: oldScale.x = 0.1, clampedScale = 0.1 => newScale.x = 0.11
    const clampedScale = clamp(scale, -SCALE_DELTA_MAX, SCALE_DELTA_MAX);

    const newScale = {
      x: (oldScale?.x || 1) * (1 + clampedScale),
      y: (oldScale?.y || 1) * (1 + clampedScale),
    };

    if (
      newScale.x < SCALE_MIN ||
      newScale.y < SCALE_MIN ||
      newScale.x > SCALE_MAX ||
      newScale.y > SCALE_MAX
    ) {
      return;
    }

    this.stage.scale({ x: newScale.x, y: newScale.y });

    const newPos = {
      x: referencePoint.x - referencePointTo.x * newScale.x,
      y: referencePoint.y - referencePointTo.y * newScale.y,
    };

    this.stage.position(newPos);
  };

  setCursor = (cursor: string): void => {
    this.stage.container().style.cursor = cursor;
  };
}
