import Konva from "konva";
import type { KonvaEventObject, Node } from "konva/lib/Node";
import type { Vector2d } from "konva/lib/types";
import { isAdditiveSelectEvent } from "../select-modifier";

import type { OrnateShapeConfig } from "../../shapes";

import { createLogger } from "@/utils/logger";
import { getAttachmentHostId } from "../../attachment";
import { buildNodeIndex, isNodeFrozen, reportFrozenSelection } from "../../lock/frozen";
import type { CogniteOrnate } from "../../ornate";
import { isOrnateSelectionDebugEnabled } from "../../selection-debug";
import { MIN_HIT_SCREEN_PX } from "../../shapes/min-hit-area";
import { truthy } from "../../utils/types";
import { isUserHidden } from "../../visibility";
import type { Tool, ToolType } from "../types";

const log = createLogger("select-tool");

const MOUSE_DRAG_THRESHOLD_PX = 5;

type Box = { x: number; y: number; width: number; height: number };

const boxFullyInside = (inner: Box, outer: Box) =>
  inner.x >= outer.x &&
  inner.y >= outer.y &&
  inner.x + inner.width <= outer.x + outer.width &&
  inner.y + inner.height <= outer.y + outer.height;

function normalizeClientRect(box: {
  x: number;
  y: number;
  width: number;
  height: number;
}) {
  const left = Math.min(box.x, box.x + box.width);
  const top = Math.min(box.y, box.y + box.height);
  return {
    x: left,
    y: top,
    width: Math.abs(box.width),
    height: Math.abs(box.height),
  };
}

/**
 * Opens the text editor on an existing text. False when it can't be edited (not a text, locked,
 * or a view-only canvas), so callers can tell whether the gesture or key was used.
 */
export function startTextEdit(ornate: CogniteOrnate, node: Konva.Node | undefined): boolean {
  if (!node || ornate.readOnly || node.attrs.type !== "TEXT") return false;
  if (isNodeFrozen(node, buildNodeIndex(ornate))) {
    reportFrozenSelection(ornate, [node]);
    return false;
  }
  (ornate.tools.TEXT as { onTextEdit: (n: Konva.Text) => void }).onTextEdit(node as Konva.Text);
  return true;
}

export class SelectTool implements Tool {
  ornate: CogniteOrnate;
  dragStartPosition: Vector2d | undefined;
  highlightAreaNode: Konva.Rect | undefined;
  initialTarget: Konva.Node | undefined;
  /** The press started on a selected node that is frozen, so dragging it must do nothing. */
  private lockedGesture = false;
  private lockedAttemptReported = false;
  /** The press started on the selection's box (not on a shape), so a drag moves the selection. */
  private selectionBoxGesture = false;
  name: ToolType = "SELECT";
  constructor(instance: CogniteOrnate) {
    this.ornate = instance;
  }

  private destroyHighlightRects = () => {
    this.ornate.stage.find(".ornate-highlight-area").forEach((node) => node.destroy());
    this.highlightAreaNode = undefined;
  };

  private resetGestureState = () => {
    this.destroyHighlightRects();
    this.initialTarget = undefined;
    this.dragStartPosition = undefined;
    this.lockedGesture = false;
    this.lockedAttemptReported = false;
    this.selectionBoxGesture = false;
  };

  /** A release the tool's own mouse up did not finish (outside the stage, or a failed press). */
  private onWindowMouseUp = () => {
    if (this.dragStartPosition) this.resetGestureState();
  };

  /** The transformer's "back" rect: the box around the selection. */
  private isSelectionBox = (target: Konva.Node) =>
    target.name() === "back" &&
    (target.getParent() as unknown) === (this.ornate.transformer as unknown);

  /**
   * The selectable shape under the pointer, looking through the selection box. The box itself
   * covers the spot, so shapes are tested one by one, topmost first.
   */
  private findSelectableUnderPointer = (): Konva.Node | undefined => {
    const stage = this.ornate.stage;
    const pointer = stage.getPointerPosition();
    if (!pointer) return undefined;
    const point = { x: pointer.x, y: pointer.y, width: 0, height: 0 };
    // A thin shape's hit area reaches past its box, up to half the minimum hit size on each side.
    const slop = MIN_HIT_SCREEN_PX / 2;
    const shapes = this.ornate.layers.main.find((node: Konva.Node) => node.getType() === "Shape");
    for (let i = shapes.length - 1; i >= 0; i--) {
      const shape = shapes[i] as Konva.Shape;
      if (!shape.isVisible() || !shape.isListening() || isUserHidden(shape)) continue;
      if (shape.attrs.preventSerialize && !shape.attrs.forceSelectGroup) continue;
      const box = shape.getClientRect();
      if (
        !Konva.Util.haveIntersection(
          {
            x: box.x - slop,
            y: box.y - slop,
            width: box.width + 2 * slop,
            height: box.height + 2 * slop,
          },
          point
        )
      ) {
        continue;
      }
      if (!shape.intersects(pointer)) continue;
      if (shape.attrs.unselectable === true) return undefined;
      if (shape.attrs.type) return shape;
      const groupId = shape.attrs.groupId;
      if (shape.attrs.forceSelectGroup === true && typeof groupId === "string" && groupId) {
        const group = this.ornate.getNodeById(groupId);
        if (group && group.attrs?.unselectable !== true) return group;
      }
      return undefined;
    }
    return undefined;
  };

  private getDrawingsForAreaSelect = () => {
    return Object.values(this.ornate.layers)
      .flatMap((layer) => layer.children?.filter((c) => !c.attrs.preventSerialize))
      .filter(truthy);
  };

  private selectByAreaIntersection(
    selectionBox: { x: number; y: number; width: number; height: number },
    shiftKey: boolean
  ) {
    const index = buildNodeIndex(this.ornate);
    const hits = this.getDrawingsForAreaSelect()
      .filter((shape) => {
        // A marquee never picks up hidden or locked shapes.
        if (isUserHidden(shape) || isNodeFrozen(shape, index)) return false;
        const shapeRect = shape?.getClientRect();
        if (!shapeRect) return false;
        // A marquee drawn entirely inside a document is aimed at what is on it, not the document.
        if (shape.attrs?.type === "FILE_URL" && boxFullyInside(selectionBox, shapeRect)) {
          return false;
        }
        return Konva.Util.haveIntersection(selectionBox, shapeRect);
      })
      .filter(truthy);

    const hitIds = new Set(hits.map((n) => n.id()));
    const selected = hits.filter((shape) => {
      const host = getAttachmentHostId(shape);
      return host === undefined || !hitIds.has(host);
    });

    this.ornate.transformer.setSelectedNodes(selected as Node<OrnateShapeConfig>[], shiftKey);
  }

  onDestroy = () => {
    this.ornate.transformer.setSelectedNodes([]);
  };

  onDblClick = (e: KonvaEventObject<MouseEvent>) => {
    if (e.target.name().includes("_anchor")) return;
    // A selected text sits under the selection's box, which is what the pointer actually hits.
    const target = this.isSelectionBox(e.target) ? this.findSelectableUnderPointer() : e.target;
    startTextEdit(this.ornate, target);
  };

  onMouseDown = (e: KonvaEventObject<MouseEvent>) => {
    if (e.target.name().includes("_anchor")) return; // Ignore transform anchor points
    const pos = this.ornate.stage.getRelativePointerPosition();
    if (!pos) return;
    this.dragStartPosition = pos;
    this.initialTarget = e.target;
    this.lockedAttemptReported = false;
    // Registered before anything that can fail, so the release always ends the gesture.
    window.addEventListener("mouseup", this.onWindowMouseUp, { once: true });
    if (this.isSelectionBox(e.target)) {
      // A press inside the selection's box grabs the selection: Konva moves the shapes if the
      // pointer drags, and a plain click is resolved on mouse up. No marquee either way.
      this.selectionBoxGesture = true;
      this.initialTarget = undefined;
      const index = buildNodeIndex(this.ornate);
      const nodes = this.ornate.transformer.nodes();
      this.lockedGesture = nodes.length > 0 && nodes.every((node) => isNodeFrozen(node, index));
      return;
    }
    if (isOrnateSelectionDebugEnabled()) {
      // eslint-disable-next-line no-console
      log.debug("[SelectTool] onMouseDown target:", {
        className: e.target.getClassName(),
        id: e.target.id(),
        attrs: { ...e.target.attrs },
      });
    }
    const currentTransformerNodeIds = this.ornate.transformer.nodes().map((node) => node.id());
    this.lockedGesture = false;
    this.lockedAttemptReported = false;
    if (currentTransformerNodeIds.includes(this.initialTarget.id())) {
      this.lockedGesture = isNodeFrozen(this.initialTarget, buildNodeIndex(this.ornate));
    }
    const isHighlighting =
      this.initialTarget.attrs.unselectable === true ||
      !currentTransformerNodeIds.includes(this.initialTarget.id());
    if (isHighlighting) {
      this.highlightAreaNode = new Konva.Rect({
        x: this.dragStartPosition.x,
        y: this.dragStartPosition.y,
        fill: "rgba(74, 103, 251, 0.3)",
        stroke: "rgba(74, 103, 251, 0.9)",
        name: "ornate-highlight-area",
        preventSerialize: true,
      });
      this.ornate.layers.top.add(this.highlightAreaNode);
    }
  };

  onMouseMove = () => {
    if (this.lockedGesture && this.dragStartPosition && !this.highlightAreaNode) {
      const pos = this.ornate.stage.getRelativePointerPosition();
      if (
        pos &&
        Math.abs(pos.x - this.dragStartPosition.x) + Math.abs(pos.y - this.dragStartPosition.y) >
          MOUSE_DRAG_THRESHOLD_PX
      ) {
        this.ornate.stage.container().style.cursor = "not-allowed";
        if (!this.lockedAttemptReported) {
          this.lockedAttemptReported = true;
          reportFrozenSelection(this.ornate, this.ornate.transformer.nodes());
        }
      }
    }
    if (this.dragStartPosition && this.highlightAreaNode) {
      const currentRelativeMousePos = this.ornate.stage.getRelativePointerPosition();
      if (!currentRelativeMousePos) return;
      this.highlightAreaNode.width(currentRelativeMousePos.x - this.dragStartPosition.x);
      this.highlightAreaNode.height(currentRelativeMousePos.y - this.dragStartPosition.y);
    }
  };

  onMouseUp = (e: KonvaEventObject<MouseEvent>) => {
    // Shift, or Cmd (Mac) / Ctrl (elsewhere): add to the selection instead of replacing it.
    const additive = isAdditiveSelectEvent(e.evt);
    if (e.target.name().includes("_anchor")) {
      this.resetGestureState();
      return;
    }

    const currentRelativeMousePos = this.ornate.stage.getRelativePointerPosition();
    if (!currentRelativeMousePos || !this.dragStartPosition) {
      this.resetGestureState();
      return;
    }

    const mouseHasMoved =
      Math.abs(this.dragStartPosition.x - currentRelativeMousePos.x) +
        Math.abs(this.dragStartPosition.y - currentRelativeMousePos.y) >
      MOUSE_DRAG_THRESHOLD_PX;

    if (this.selectionBoxGesture) {
      // A drag was the move itself (Konva did it). A click lands on whatever is under the box:
      // another shape — or one shape of a multi-selection — becomes the selection; empty space
      // or the only selected shape keeps it.
      if (!mouseHasMoved) {
        const hit = this.findSelectableUnderPointer();
        if (hit) {
          const selectedIds = this.ornate.transformer.nodes().map((node) => node.id());
          if (!selectedIds.includes(hit.id()) || additive || selectedIds.length > 1) {
            this.ornate.transformer.setSelectedNodes([hit as Node<OrnateShapeConfig>], additive);
          } else {
            // A plain click on the only selected shape: for a text, that starts editing.
            startTextEdit(this.ornate, hit);
          }
        }
      }
      this.resetGestureState();
      return;
    }

    let selectionBox: ReturnType<typeof normalizeClientRect> | undefined;
    if (this.highlightAreaNode) {
      selectionBox = normalizeClientRect(this.highlightAreaNode.getClientRect());
    }
    this.destroyHighlightRects();

    // Inner nodes of FILE_URL (image, label, etc.) have no attrs.type but use forceSelectGroup + groupId.
    // They must use the "selectable" path so setSelectedNodes runs and the transformer resolves the group.
    const canResolveViaGroup =
      this.initialTarget?.attrs?.forceSelectGroup === true &&
      typeof this.initialTarget?.attrs?.groupId === "string" &&
      this.initialTarget.attrs.groupId.length > 0;

    const initialTargetIsSelectable =
      this.initialTarget != null &&
      (!!this.initialTarget.attrs?.type || canResolveViaGroup) &&
      this.initialTarget.attrs.unselectable !== true;

    if (!initialTargetIsSelectable) {
      if (mouseHasMoved && selectionBox) {
        this.selectByAreaIntersection(selectionBox, additive);
      } else {
        const fallbackGroupId = this.initialTarget?.attrs?.groupId;
        const fallbackNode = fallbackGroupId ? this.ornate.getNodeById(fallbackGroupId) : undefined;
        if (fallbackNode && fallbackNode.attrs?.unselectable !== true) {
          this.ornate.transformer.setSelectedNodes(
            [fallbackNode as Node<OrnateShapeConfig>],
            additive
          );
        } else {
          this.ornate.transformer.setSelectedNodes([], additive);
        }
      }
      this.initialTarget = undefined;
      this.dragStartPosition = undefined;
      return;
    }

    const initialTargetWasSelected = this.ornate.transformer
      .nodes()
      .some((node) => node.id() === this.initialTarget?.id());

    if (initialTargetWasSelected && this.initialTarget) {
      if (mouseHasMoved) {
        if (this.ornate.transformer.nodes().length === 0 && selectionBox) {
          this.selectByAreaIntersection(selectionBox, additive);
        }
        // else: let transform / drag proceed
      }
      // Re-click on the only selected shape: keep selection. Clearing here caused
      // apparent "can't select" after save/export/rules (FP-13).
      // A modifier-click without movement toggles it out of the selection instead, and a plain
      // click on one shape of a multi-selection selects just that shape.
      if (additive && !mouseHasMoved) {
        this.ornate.transformer.setSelectedNodes(
          [this.initialTarget as Node<OrnateShapeConfig>],
          true
        );
      } else if (!mouseHasMoved && this.ornate.transformer.nodes().length > 1) {
        this.ornate.transformer.setSelectedNodes(
          [this.initialTarget as Node<OrnateShapeConfig>],
          false
        );
      } else if (!mouseHasMoved) {
        startTextEdit(this.ornate, this.initialTarget);
      }
    }

    if (isOrnateSelectionDebugEnabled()) {
      // eslint-disable-next-line no-console
      log.debug("[SelectTool] onMouseUp", {
        initialTargetIsSelectable,
        canResolveViaGroup,
        initialTargetWasSelected,
        mouseHasMoved,
        transformerNodeIds: this.ornate.transformer.nodes().map((n) => n.id()),
      });
    }

    if (!initialTargetWasSelected && this.initialTarget) {
      if (mouseHasMoved && selectionBox) {
        this.selectByAreaIntersection(selectionBox, additive);
      } else if (!mouseHasMoved) {
        this.ornate.transformer.setSelectedNodes(
          [this.initialTarget as Node<OrnateShapeConfig>],
          additive
        );
      }
    }

    this.initialTarget = undefined;
    this.dragStartPosition = undefined;
  };
}
