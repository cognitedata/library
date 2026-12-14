import Konva from "konva";
import type { Node, NodeConfig } from "konva/lib/Node";
import noop from "lodash/noop";

import { createLogger } from "@/utils/logger";

import { applyFileCascade, isFileUrlDragNode } from "./actions/cascade";
import { getAttachmentHostId } from "./attachment";
import { HISTORY_LABELS } from "./history/labels";
import { buildNodeIndex, isNodeFrozen } from "./lock/frozen";
import type { CogniteOrnate } from "./ornate";
import { isOrnateSelectionDebugEnabled } from "./selection-debug";
import type { OrnateShapeConfig } from "./shapes";
import { applyTextResize, roundTextFontSize } from "./utils/text-resize";

const log = createLogger("OrnateTransformer");

/** Blueprint shapes store semantic type on attrs.type; Konva also uses Group/File_URL by name. */
function nodeHasSelectableBlueprintType(node: Konva.Node): boolean {
  const t = node.attrs?.type;
  if (t !== undefined && t !== null && t !== "") {
    return true;
  }
  if (node.getClassName() === "Group" && node.attrs?.name === "FILE_URL") {
    return true;
  }
  return false;
}

const ALL_ANCHORS = [
  "top-left",
  "top-center",
  "top-right",
  "middle-right",
  "middle-left",
  "bottom-left",
  "bottom-center",
  "bottom-right",
];
const TEXT_ANCHORS = [
  "top-left",
  "top-right",
  "middle-right",
  "middle-left",
  "bottom-left",
  "bottom-right",
];

/** Screen pixels between a thin selection's body and its handles once they are moved out. */
const THIN_SELECTION_GAP_PX = 3;

type Box = { x: number; y: number; width: number; height: number };
type Point = { x: number; y: number };

/** A node's own geometry in its own frame: no stroke, no shadow, no transform. */
const GEOMETRY_ONLY = { skipTransform: true, skipShadow: true, skipStroke: true } as const;

function boxCorners(box: Box): Point[] {
  return [
    { x: box.x, y: box.y },
    { x: box.x + box.width, y: box.y },
    { x: box.x + box.width, y: box.y + box.height },
    { x: box.x, y: box.y + box.height },
  ];
}

function boundsOf(points: Point[]): Box {
  const xs = points.map((p) => p.x);
  const ys = points.map((p) => p.y);
  const x = Math.min(...xs);
  const y = Math.min(...ys);
  return { x, y, width: Math.max(...xs) - x, height: Math.max(...ys) - y };
}

/**
 * How far a shape's stroke reaches past its geometry along each of its own axes, in its own units.
 * A stroke with `strokeScaleEnabled: false` (annotations, linked shapes) keeps its width on screen
 * at any zoom, so each axis converts it by that axis' own screen scale; any other stroke scales
 * with the shape and reaches half its width.
 */
function strokeGrow(shape: Konva.Shape, scalableOnly: boolean): Point {
  if (!shape.hasStroke()) return { x: 0, y: 0 };
  const half = shape.strokeWidth() / 2;
  if (shape.strokeScaleEnabled()) return { x: half, y: half };
  if (scalableOnly) return { x: 0, y: 0 };
  const m = shape.getAbsoluteTransform().getMatrix();
  const unitX = Math.hypot(m[0], m[1]);
  const unitY = Math.hypot(m[2], m[3]);
  return { x: unitX > 0 ? half / unitX : 0, y: unitY > 0 ? half / unitY : 0 };
}

function hasStrokedDescendant(container: Konva.Container): boolean {
  return container.find((n: Konva.Node) => n instanceof Konva.Shape && n.hasStroke()).length > 0;
}

/**
 * The node's outermost painted extent in its own frame (the frame `getClientRect` measures with
 * `skipTransform`): its geometry grown on each side by its stroke as it is drawn. A group is the
 * union of its visible children, each grown by its own stroke. A node with no stroke anywhere
 * inside it, such as a sheet, is exactly Konva's geometry box.
 */
function paintedLocalBox(node: Konva.Node, scalableOnly = false): Box {
  if (node instanceof Konva.Shape) {
    const box = node.getClientRect(GEOMETRY_ONLY);
    const grow = strokeGrow(node, scalableOnly);
    const bounds = boundsOf(boxCorners(box));
    return {
      x: bounds.x - grow.x,
      y: bounds.y - grow.y,
      width: bounds.width + 2 * grow.x,
      height: bounds.height + 2 * grow.y,
    };
  }
  if (node instanceof Konva.Container && hasStrokedDescendant(node)) {
    const points = node
      .getChildren((child) => child.isVisible())
      .flatMap((child) => {
        const toParent = child.getTransform();
        return boxCorners(paintedLocalBox(child, scalableOnly)).map((corner) =>
          toParent.point(corner)
        );
      });
    if (points.length > 0) return boundsOf(points);
  }
  return node.getClientRect(GEOMETRY_ONLY);
}

/** Distances between the painted box and the scalable box, along the transformer's rotated axes. */
type Margins = { left: number; top: number; right: number; bottom: number };
type FitAttrs = { x: number; y: number; width: number; height: number; rotation: number };

const NO_MARGINS: Margins = { left: 0, top: 0, right: 0, bottom: 0 };

/**
 * Moves one axis' two edges inward (`direction` 1) or back outward (-1) by their margins. `start`
 * is where the box begins along the axis and `size` its signed length. Konva maps the old box's
 * near edge to `start` even when `size` is negative (a flip), so with a flip the near margin
 * moves the start the other way. Without flips the near edge is whichever is lower.
 */
function shiftAxis(
  start: number,
  size: number,
  near: number,
  far: number,
  direction: 1 | -1,
  flipEnabled: boolean
) {
  const sign = size < 0 ? -1 : 1;
  const startMargin = sign < 0 && !flipEnabled ? far : near;
  const length =
    direction === 1 ? Math.max(Math.abs(size) - near - far, 0) : Math.abs(size) + near + far;
  return { start: start + direction * sign * startMargin, size: sign * length };
}

export class OrnateTransformer extends Konva.Transformer {
  onSelectNodes: (nodes: Node<NodeConfig>[]) => void = noop;
  ornateInstance?: CogniteOrnate;

  /** Last known x/y/scale per FILE_URL node id during an active drag/transform (for overlay cascade). */
  private fileNodePreviousPositions = new Map<
    string,
    { x: number; y: number; scaleX: number; scaleY: number }
  >();

  /** Frozen (locked) nodes in the selection and where they were when the gesture started. */
  private frozenAnchors = new Map<Konva.Node, { x: number; y: number }>();
  private gestureCaptured = false;

  private beginGesture() {
    if (this.gestureCaptured) return;
    this.gestureCaptured = true;
    this.fileNodePreviousPositions.clear();
    this.frozenAnchors.clear();
    let captured = false;
    try {
      const index = this.ornateInstance?.layers ? buildNodeIndex(this.ornateInstance) : undefined;
      for (const node of this.nodes()) {
        if (index ? isNodeFrozen(node, index) : node.attrs.locked === true) {
          this.frozenAnchors.set(node, { x: node.x(), y: node.y() });
        }
      }
      for (const node of this.nodes()) {
        if (isFileUrlDragNode(node) && !this.frozenAnchors.has(node)) {
          this.fileNodePreviousPositions.set(node.id(), {
            x: node.x(),
            y: node.y(),
            scaleX: node.scaleX(),
            scaleY: node.scaleY(),
          });
        }
      }
      captured = true;
    } finally {
      // A half-captured gesture would cascade from stale positions on every later drag.
      if (!captured) this.endGesture();
    }
  }

  private endGesture() {
    this.fileNodePreviousPositions.clear();
    this.frozenAnchors.clear();
    this.gestureCaptured = false;
  }

  /**
   * Handle padding in screen pixels. When the selection is thinner on screen than two handles,
   * they cover most of its body and a press on it resizes instead of moving it, so the handles
   * sit outside the body; any other selection keeps them on its edges (0). Text only counts its
   * width, since a text's height follows its content and it has no handle along it.
   */
  private paddingForSelection(): number {
    if (this.nodes().length === 0 || !this.resizeEnabled()) return 0;
    const anchor = this.anchorSize();
    const textOnly = this.nodes().every((n) => n instanceof Konva.Text);
    const shortSide = textOnly
      ? Math.abs(this.width())
      : Math.min(Math.abs(this.width()), Math.abs(this.height()));
    return shortSide < 2 * (anchor + THIN_SELECTION_GAP_PX)
      ? anchor / 2 + THIN_SELECTION_GAP_PX
      : 0;
  }

  /**
   * Konva measures each node with its stroke added in the node's own units, which is wrong for a
   * stroke that keeps its screen width and for the strokes inside a group. This measures the
   * outermost painted edge instead (`paintedLocalBox`), so the box touches it on every side.
   */
  __getNodeRect() {
    if (!this.getNode()) return super.__getNodeRect();
    return this.rotatedRect(false);
  }

  /** The nodes' box in the transformer's rotated frame, painted or scalable (see `fitMargins`). */
  private rotatedRect(scalableOnly: boolean) {
    const points = this.nodes().flatMap((node) => {
      const toAbsolute = node.getAbsoluteTransform();
      return boxCorners(paintedLocalBox(node, scalableOnly)).map((corner) =>
        toAbsolute.point(corner)
      );
    });
    const rotation = Konva.getAngle(this.rotation());
    const unrotate = new Konva.Transform();
    unrotate.rotate(-rotation);
    const bounds = boundsOf(points.map((point) => unrotate.point(point)));
    const origin = unrotate.invert().point({ x: bounds.x, y: bounds.y });
    return { x: origin.x, y: origin.y, width: bounds.width, height: bounds.height, rotation };
  }

  /** Set only while `_fitNodesInto` reads the box Konva scales from; see there. */
  private scalableBoxPending = false;

  _getNodeRect() {
    if (this.scalableBoxPending) {
      this.scalableBoxPending = false;
      return this.rotatedRect(true);
    }
    return super._getNodeRect();
  }

  /**
   * How far the painted box reaches past the part of the nodes that scales with them: outlines
   * that keep their screen width (`strokeScaleEnabled: false`) are painted but do not scale.
   */
  private fitMargins(): Margins {
    const painted = this.rotatedRect(false);
    const scalable = this.rotatedRect(true);
    const toFrame = new Konva.Transform();
    toFrame.rotate(-painted.rotation);
    const paintedOrigin = toFrame.point(painted);
    const scalableOrigin = toFrame.point(scalable);
    const margins = {
      left: scalableOrigin.x - paintedOrigin.x,
      top: scalableOrigin.y - paintedOrigin.y,
      right: paintedOrigin.x + painted.width - (scalableOrigin.x + scalable.width),
      bottom: paintedOrigin.y + painted.height - (scalableOrigin.y + scalable.height),
    };
    const clean = (value: number) => (value > 1e-9 ? value : 0);
    return {
      left: clean(margins.left),
      top: clean(margins.top),
      right: clean(margins.right),
      bottom: clean(margins.bottom),
    };
  }

  /** Converts a painted-box fit into the scalable-box fit that has the same painted result. */
  private shiftFit(attrs: FitAttrs, margins: Margins, direction: 1 | -1): FitAttrs {
    const flip = this.flipEnabled();
    const across = shiftAxis(0, attrs.width, margins.left, margins.right, direction, flip);
    const down = shiftAxis(0, attrs.height, margins.top, margins.bottom, direction, flip);
    const rotate = new Konva.Transform();
    rotate.rotate(attrs.rotation);
    const offset = rotate.point({ x: across.start, y: down.start });
    return {
      ...attrs,
      x: attrs.x + offset.x,
      y: attrs.y + offset.y,
      width: across.size,
      height: down.size,
    };
  }

  /**
   * Konva fits the nodes by the change from the old box to the new one, so everything inside
   * those boxes is scaled. The painted box includes outlines that do not scale, which would make
   * them grow with the shape and move the fixed corner. So Konva is given the scalable boxes
   * instead; the handles and `boundBoxFunc` still work on the painted box the user drags.
   */
  _fitNodesInto(newAttrs: FitAttrs, evt?: unknown) {
    const margins = this.getNode() ? this.fitMargins() : NO_MARGINS;
    const noMargins = Object.values(margins).every((value) => value === 0);
    if (noMargins) {
      super._fitNodesInto(newAttrs, evt);
      return;
    }
    const painted = this.rotatedRect(false);
    const boundBoxFunc = this.boundBoxFunc();
    if (boundBoxFunc) {
      this.attrs.boundBoxFunc = (_old: FitAttrs, proposed: FitAttrs) => {
        const bounded = boundBoxFunc(painted, this.shiftFit(proposed, margins, -1));
        return bounded ? this.shiftFit(bounded, margins, 1) : bounded;
      };
    }
    this.scalableBoxPending = true;
    try {
      super._fitNodesInto(this.shiftFit(newAttrs, margins, 1), evt);
    } finally {
      this.scalableBoxPending = false;
      if (boundBoxFunc) this.attrs.boundBoxFunc = boundBoxFunc;
    }
  }

  private outlineCache: Point[][] | undefined;

  _resetTransformCache(): void {
    this.outlineCache = undefined;
    super._resetTransformCache();
  }

  /**
   * One outline per selected node, as the corners of its box in the coordinates of the transformer's
   * `back` shape (screen pixels), so a rotated node gets a rotated outline. Each box is the node's
   * outermost painted extent (`paintedLocalBox`), the same the single-selection box uses, so it
   * touches the furthest-out edge on every side. It is measured in the node's own frame, so it works
   * for rotated or flipped nodes and for a box with a zero-length side, such as a straight line.
   * Measured once per `update()`; the scene and hit functions both read it on every draw.
   */
  selectionOutlines(): Point[][] {
    if (this.outlineCache) return this.outlineCache;
    const back = this.findOne(".back");
    if (!back) return [];
    const toBack = back.getAbsoluteTransform().copy().invert();
    this.outlineCache = this.nodes().map((node) => {
      const toAbsolute = node.getAbsoluteTransform();
      return boxCorners(paintedLocalBox(node)).map((corner) =>
        toBack.point(toAbsolute.point(corner))
      );
    });
    return this.outlineCache;
  }

  /**
   * With several nodes selected, `back` outlines each node and only those outlines are grabbable,
   * instead of one box around the lot. A single node keeps Konva's own box and hit area.
   */
  private installPerNodeOutlines() {
    const back = this.findOne(".back") as Konva.Shape | undefined;
    if (!back) return;
    const drawOutlines = (context: Konva.Context, shape: Konva.Shape) => {
      context.beginPath();
      for (const outline of this.selectionOutlines()) {
        outline.forEach((corner, i) =>
          i === 0 ? context.moveTo(corner.x, corner.y) : context.lineTo(corner.x, corner.y)
        );
        context.closePath();
      }
      context.fillStrokeShape(shape);
    };
    const konvaScene = back.sceneFunc();
    const konvaHit = back.hitFunc();
    back.sceneFunc((context, shape) => {
      if (this.nodes().length > 1) drawOutlines(context, shape);
      else konvaScene.call(shape, context, shape);
    });
    back.hitFunc((context, shape) => {
      if (this.nodes().length <= 1) konvaHit?.call(shape, context, shape);
      else if (this.shouldOverdrawWholeArea()) drawOutlines(context, shape);
    });
  }

  update(): void {
    // Konva also updates mid-resize; moving the handles then would jump them away from the pointer.
    this.outlineCache = undefined;
    if (!this.isTransforming()) this.padding(this.paddingForSelection());
    super.update();
    this.outlineCache = undefined;
  }

  private runCascade() {
    if (!this.ornateInstance?.layers?.main) {
      return;
    }
    const selectedNodes = this.nodes();

    // Frozen nodes in a mixed selection stay exactly where they were.
    for (const [node, anchor] of this.frozenAnchors) {
      if (node.x() !== anchor.x || node.y() !== anchor.y) node.position(anchor);
    }

    for (const node of selectedNodes) {
      if (!isFileUrlDragNode(node) || this.frozenAnchors.has(node)) {
        continue;
      }
      const prev = this.fileNodePreviousPositions.get(node.id());
      if (!prev) {
        continue;
      }
      applyFileCascade(this.ornateInstance, node, prev, selectedNodes);
      this.fileNodePreviousPositions.set(node.id(), {
        x: node.x(),
        y: node.y(),
        scaleX: node.scaleX(),
        scaleY: node.scaleY(),
      });
    }
  }

  constructor(ornateInstance?: CogniteOrnate) {
    super({ attrs: { preventSerialize: true } });
    this.ornateInstance = ornateInstance;

    this.hide();
    // Konva's "back" rect is the transformer's box. With this on, a press anywhere inside the box
    // (not just on the shape's pixels, e.g. the thin line of a polyline) grabs the selection.
    // It stays off for the Hand tool (which pans) and on view-only canvases.
    (this as { shouldOverdrawWholeArea: () => boolean }).shouldOverdrawWholeArea = () =>
      this.ornateInstance?.readOnly !== true && this.ornateInstance?.activeTool?.name !== "HAND";
    this.installPerNodeOutlines();

    this.on("dragstart transformstart", () => {
      this.beginGesture();
    });

    this.findOne(".back")?.on("dragstart.ornateCascade", () => {
      this.beginGesture();
    });

    // Text never keeps a scale: a corner handle resizes the font, a side handle the wrap width,
    // so the font size shown in the menu is always the size on the canvas.
    this.on("transform", () => {
      const anchor = this.getActiveAnchor();
      for (const node of this.nodes()) {
        if (node instanceof Konva.Text) applyTextResize(node, anchor);
      }
    });

    // Konva.Transformer supports dragmove + transform (not transformmove); see Konva API.
    this.on("dragmove transform", () => {
      this.runCascade();
    });

    // A selected document's box is measured from its pixels; when a (restored) PDF finishes
    // mounting it changes size without an attribute event, so the box must be refreshed.
    ornateInstance?.stage?.on("fileUrlRasterReady.ornateTransformer", () => {
      if (this.nodes().some((node) => node.attrs?.type === "FILE_URL")) this.forceUpdate();
    });

    this.on("dragend", () => {
      try {
        this.runCascade();
      } finally {
        this.endGesture();
        ornateInstance?.emitSaveEvent({ history: HISTORY_LABELS.move });
      }
    });
    this.on("transformend", () => {
      try {
        for (const node of this.nodes()) {
          if (node instanceof Konva.Text) roundTextFontSize(node);
        }
        this.runCascade();
      } finally {
        this.endGesture();
        // The resize may have made the selection thin, or no longer thin.
        if (this.padding() !== this.paddingForSelection()) this.update();
        ornateInstance?.emitSaveEvent({ history: HISTORY_LABELS.transform });
      }
    });
  }

  setSelectedNodes = (highlightedNodes: Node<OrnateShapeConfig>[], additive = false) => {
    if (isOrnateSelectionDebugEnabled()) {
      log.debug(
        "setSelectedNodes input:",
        highlightedNodes.map((n) => ({
          id: n.id(),
          type: n.attrs?.type,
          className: n.getClassName(),
        }))
      );
    }
    const parsedHighlightedNodes = highlightedNodes.map((node) => {
      if (node.attrs.forceSelectGroup && node.attrs.groupId) {
        const groupNodeInStage = this.ornateInstance?.stage.find(`#${node.attrs.groupId}`)[0];

        if (!groupNodeInStage) {
          log.warn("Could not find group with ID: ", node.attrs.groupId, "— trying parent chain");
          let parent: Konva.Node | null = node.getParent();
          while (parent) {
            if (parent.id() === node.attrs.groupId) {
              return parent;
            }
            parent = parent.getParent();
          }
          return node;
        }
        return groupNodeInStage;
      }
      return node;
    });

    const selectedIds = this.nodes().map((node) => node.id());
    const highlightedNodeIds = parsedHighlightedNodes.map((node) => node.id());

    const missingType = parsedHighlightedNodes.filter((n) => !nodeHasSelectableBlueprintType(n));
    if (missingType.length > 0) {
      log.warn(
        "Nodes skipped for selection (missing blueprint type):",
        missingType.map((n) => ({ id: n.id(), className: n.getClassName() }))
      );
    }

    let acceptedNodes = parsedHighlightedNodes.filter(
      (node) => nodeHasSelectableBlueprintType(node) && node.attrs.unselectable !== true
    );

    // Update to accept multiple nodes
    if (additive) {
      acceptedNodes = acceptedNodes.concat(this.nodes());
      acceptedNodes = acceptedNodes.filter(
        (node) => !(selectedIds.includes(node.id()) && highlightedNodeIds.includes(node.id()))
      );
    }

    const acceptedIds = new Set(acceptedNodes.map((n) => n.id()));
    acceptedNodes = acceptedNodes.filter((node) => {
      const host = getAttachmentHostId(node);
      return host === undefined || !acceptedIds.has(host);
    });

    this.gestureCaptured = false;

    // The Transformer can affect the calculated sizing of the parent layer
    // when it's not attached any nodes, so we hide it when this is the case
    // to avoid this edge case. This is probably a Konva bug.
    if (acceptedNodes.length === 0 && this.isVisible()) {
      this.hide();
    }

    if (acceptedNodes.length > 0 && !this.isVisible()) {
      this.show();
    }
    this.nodes().forEach((node) => {
      node.setDraggable(false);
    });
    this.nodes(acceptedNodes);
    const readOnly = this.ornateInstance?.readOnly === true;
    const index = this.ornateInstance?.layers ? buildNodeIndex(this.ornateInstance) : undefined;
    const frozenOf = (node: Konva.Node) =>
      index ? isNodeFrozen(node, index) : node.attrs.locked === true;
    acceptedNodes.forEach((node) => {
      node.setDraggable(!readOnly && !frozenOf(node));
    });

    // Resize / rotate would distort a frozen node, so a selection containing one gets neither.
    const anyFrozen = acceptedNodes.some(frozenOf);
    // Dragging the box moves the whole selection, so it needs at least one movable node.
    this.findOne(".back")?.draggable(
      !readOnly && acceptedNodes.length > 0 && !acceptedNodes.every(frozenOf)
    );
    // A text's height follows its content, so a text-only selection has no top/bottom handles.
    const textOnly =
      acceptedNodes.length > 0 && acceptedNodes.every((n) => n instanceof Konva.Text);
    this.enabledAnchors(textOnly ? TEXT_ANCHORS : ALL_ANCHORS);
    if (acceptedNodes.length === 0) {
      this.resizeEnabled(true);
      this.rotateEnabled(true);
    } else if (readOnly || acceptedNodes.length > 1) {
      // A multi-selection is outlined per node and can only be moved, not resized or rotated.
      this.resizeEnabled(false);
      this.rotateEnabled(false);
    } else {
      this.resizeEnabled(!anyFrozen);
      this.rotateEnabled(!anyFrozen);
    }

    if (isOrnateSelectionDebugEnabled()) {
      log.debug(
        "setSelectedNodes accepted:",
        acceptedNodes.map((n) => ({ id: n.id(), type: n.attrs?.type }))
      );
    }

    this.fire("nodes-update");

    this.onSelectNodes(acceptedNodes);
  };

  destroy(): this {
    this.ornateInstance?.stage?.off("fileUrlRasterReady.ornateTransformer");
    return super.destroy();
  }
}
