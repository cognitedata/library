import type { BlueprintDefinition } from "@/Blueprint/typings";
import { fillWithoutSelectionWash, isSelectionWash } from "@/Blueprint/utils/annotation-targets";
import { createLogger } from "@/utils/logger";
import { perfSpan } from "@/utils/perf";
import Konva from "konva";
import cloneDeep from "lodash/cloneDeep";
import throttle from "lodash/throttle";

import { isBlockingSurfaceOpen } from "@/utils/blocking-surfaces";
import { moveOverlayToBandTop, raiseOverlaysAboveHosts } from "./arrange/arrange";
import { hasStampedZOrder, sortContainerByZOrder } from "./arrange/z-order";
import {
  drawingWrapperId,
  drawingWrapperKey,
  migrateLegacyDrawingWrappers,
} from "./drawing-wrapper";
import { fileUrlNodeHasPdfContent, fileUrlShapesFullyHydratedOnCanvas } from "./file-url-hydration";
import { CanvasHistory } from "./history/canvas-history";
import { OrnateInteractions } from "./ornate-interactions";
import { OrnateTransformer } from "./ornate-transformer";
import {
  type ZoomRect,
  fitScaleForRect,
  resolveOrnateZoomRect,
  unionZoomRects,
  zoomStageLocationForRect,
} from "./ornate-zoom";
import { SELECTION_RUNTIME_ATTRS } from "./runtime-attrs";
import type { OrnateFileURLConfig, OrnateShapeConfig, Shape } from "./shapes";
import { toKonva } from "./shapes";
import { isFileUrlLoadInFlight } from "./shapes/file-url/file-url";
import {
  type VisibleFileUrlNode,
  cancelDebouncedFileUrlRasterUpdates,
  debouncedUpdateFileUrlRasters,
} from "./shapes/file-url/file-url-raster";
import { clearParkedRasters } from "./shapes/file-url/parked-raster-cache";
import { isTypingTarget } from "./shortcuts/registry";
import type { Tool, ToolNodeStyle, ToolType } from "./tools";
import {
  CircleTool,
  HandTool,
  LineTool,
  ListTool,
  RectTool,
  SelectTool,
  StampTool,
  TextTool,
} from "./tools";
import { PathTool } from "./tools/path-tool";
import { TEXT_EDIT_BORDER_NAME, withoutTextEditBorders } from "./tools/text-tool/text-edit-border";
import { renderBackgroundIntoLayer } from "./utils/background";
import { getDefaultToolStyles } from "./utils/colors";
import { downloadURL } from "./utils/download-url";
import { SAVED_ATTRS, attrsWithoutLook } from "./utils/shape-look";
import { isUserHidden } from "./visibility";

const log = createLogger("CogniteOrnate");

export type CogniteOrnateOptions = {
  container: string;
  layers?: Record<string, Konva.Layer>;
  defaultTool?: ToolType;
  /** When true, only HAND and SELECT tools are allowed; shapes cannot be moved or transformed. */
  readOnly?: boolean;
};

export type OrnateShapeObject = {
  attrs: OrnateShapeConfig;
  className: string;
  children: OrnateShapeObject[];
};

export type OrnateExport = OrnateShapeObject[];

export type SaveEventOptions = {
  /** Undo-step label for user actions (omit for system saves). */
  history?: string;
  /** `"history"` marks saves triggered by undo/redo itself. */
  source?: "history";
};

/**
 * Konva's toObject() uses circular-reference tracking that assigns a property on
 * every visited object. React/Immer (or other code) may freeze attrs objects
 * (e.g. fileReference), which throws "object is not extensible".
 * Replacing attrs with a deep clone yields extensible plain objects for serialization.
 */
function unsealNodeAttrsForKonvaExport(node: Konva.Node): void {
  node.setAttrs(cloneDeep(node.getAttrs()));
  if (node instanceof Konva.Container) {
    for (const child of node.getChildren()) {
      unsealNodeAttrsForKonvaExport(child);
    }
  }
}

/** Depth-first list of every node in an ornate export (shape ids live on nested children). */
export function flattenOrnateExport(nodes: OrnateShapeObject[] | undefined): OrnateShapeObject[] {
  const out: OrnateShapeObject[] = [];
  const visit = (n: OrnateShapeObject) => {
    out.push(n);
    for (const c of n.children || []) {
      visit(c);
    }
  };
  for (const n of nodes || []) {
    visit(n);
  }
  return out;
}

export type OrnateZoomOptions = {
  scale?: number;
  duration?: number;
  /** Default `center`. Use `top-left` for FILE_URL sidebar navigation. */
  anchor?: "center" | "top-left";
  /** Viewport inset when `anchor` is `top-left`. */
  padding?: number;
};

/** Runtime-only attrs: never part of an export, a save or a load. `visible` is viewport culling. */
const RUNTIME_ONLY_ATTRS: readonly string[] = ["visible", ...SELECTION_RUNTIME_ATTRS];

/**
 * Remove the runtime-only attrs from a serialized node tree, and the selection or hover wash from a
 * fill (it goes back to the fill the wash replaced). Never mutates the input (saved data can be
 * frozen); returns the same reference when there is nothing to strip.
 */
export function stripRuntimeAttrs<T>(node: T): T {
  const o = node as { attrs?: Record<string, unknown>; children?: unknown[] } | undefined;
  if (!o || typeof o !== "object") return node;
  let next: typeof o = o;
  if (o.attrs) {
    const attrs = o.attrs;
    // Only shapes that take a wash (linked ones, or ones carrying the wash's runtime attrs) can
    // hold one; a plain drawing whose own fill happens to match a wash colour keeps it.
    const takesWash =
      SELECTION_RUNTIME_ATTRS.some((key) => key in attrs) ||
      attrs.coreAssetExternalId != null ||
      attrs.coreTimeseriesExternalId != null ||
      attrs.manualLink != null;
    const washedFill = attrs.type !== "TEXT" && takesWash && isSelectionWash(attrs.fill);
    if (washedFill || RUNTIME_ONLY_ATTRS.some((key) => key in (o.attrs as object))) {
      const rest = { ...o.attrs };
      if (washedFill) rest.fill = fillWithoutSelectionWash({ attrs: o.attrs });
      for (const key of RUNTIME_ONLY_ATTRS) delete rest[key];
      next = { ...next, attrs: rest };
    }
  }
  if (Array.isArray(o.children) && o.children.length > 0) {
    const children = o.children.map((c) => stripRuntimeAttrs(c));
    if (children.some((c, i) => c !== (o.children as unknown[])[i])) {
      next = { ...next, children };
    }
  }
  return next as T;
}

/**
 * Take every look off a serialized node tree (see `utils/shape-look.ts`) and leave out runtime-only
 * children (`preventSerialize`, e.g. the relation badges of a drawing inside a wrapper group).
 * Never mutates the input; returns the same reference when there is nothing to change.
 */
function withoutLooks<T>(node: T): T {
  const o = node as { attrs?: Record<string, unknown>; children?: unknown[] } | undefined;
  if (!o || typeof o !== "object") return node;
  let next: typeof o = o;
  if (o.attrs?.[SAVED_ATTRS]) {
    next = { ...next, attrs: attrsWithoutLook(o.attrs) };
  } else if (o.attrs?.type === "TEXT" && o.attrs._originalAttrs) {
    const { _originalAttrs, expression: _dropExpr, ...attrs } = o.attrs;
    // Text is editable while rules are active. Restore only paint, never old wording.
    for (const [key, value] of Object.entries(_originalAttrs as Record<string, unknown>)) {
      if (key === "text") continue;
      // The default opacity is not written: a load takes it off again, so a text would flip
      // between two exports on every open and save.
      if (key === "opacity" && value === 1 && !(key in attrs)) continue;
      if (value === undefined) delete attrs[key];
      else attrs[key] = value;
    }
    next = { ...next, attrs };
  }
  if (Array.isArray(o.children) && o.children.length > 0) {
    const children = o.children
      .filter((c) => !(c as { attrs?: Record<string, unknown> }).attrs?.preventSerialize)
      .map((c) => withoutLooks(c));
    if (
      children.length !== o.children.length ||
      children.some((c, i) => c !== (o.children as unknown[])[i])
    ) {
      next = { ...next, children };
    }
  }
  return next as T;
}

export class CogniteOrnate {
  public constants = {
    SCALE_MAX: 5,
    SCALE_MIN: 0.05,
    SCALE_SENSITIVITY: 0.96,
    MOUSE_WHEEL_SCALE_FACTOR: -0.00028,
    TOUCHPAD_SCALE_FACTOR: -0.006,
    SCALE_DELTA_MAX: 0.13,
    TOUCHPAD_PAN_FACTOR: 0.75,
    TOUCHPAD_PAN_DELTA_MAX: 100,
  };
  public host: HTMLDivElement;
  public stage: Konva.Stage;
  private resizeObserver: ResizeObserver;
  public interactionHandler: OrnateInteractions;
  public activeTool?: Tool;
  public layers: Record<string, Konva.Layer> = {
    background: new Konva.Layer({ name: "backgroundLayer" }),
    main: new Konva.Layer({ name: "mainLayer" }),
    top: new Konva.Layer({ name: "topLayer" }),
  };
  public style: ToolNodeStyle = {
    ...getDefaultToolStyles().shape,
    fontSize: "18",
  };
  public tools = {
    HAND: new HandTool(this),
    SELECT: new SelectTool(this),
    CIRCLE: new CircleTool(this),
    RECT: new RectTool(this),
    LINE: new LineTool(this),
    TEXT: new TextTool(this),
    PATH: new PathTool(this),
    STAMP: new StampTool(this),
    LIST: new ListTool(this),
  } as const;
  public groups: Record<string, Konva.Group> = {};
  /**
   * Blueprint-specific FileURL callbacks (getURLFunc, annotations, etc.) are not stored on Konva
   * attrs. DocumentControl merges this when building FileURLs for explode / page flip.
   */
  private fileUrlExplodeMerge?: Partial<OrnateFileURLConfig>;

  public registerFileUrlExplodeMerge(config?: Partial<OrnateFileURLConfig>): void {
    this.fileUrlExplodeMerge = config;
  }

  public getFileUrlExplodeMerge(): Partial<OrnateFileURLConfig> | undefined {
    return this.fileUrlExplodeMerge;
  }

  private _cullingEnabled = false;
  private _cullingHandler: (() => void) | null = null;

  public previousTool: Tool | undefined;
  public transformer: OrnateTransformer;
  /** Undo/redo. Recorded explicitly via `emitSaveEvent({ history })`; see `CanvasHistory`. */
  public history: CanvasHistory = new CanvasHistory(this);
  public defaultStyleAttributesByOrnateShapeId: BlueprintDefinition["defaultStyleAttributesByOrnateShapeId"] =
    {};
  public readOnly = false;

  private onDocumentKeyDown = (e: KeyboardEvent) => {
    // Space inside an input / the text editor is a space, not "pan".
    if (e.key === " " && (isTypingTarget(e.target) || isTypingTarget(document.activeElement))) {
      return;
    }
    // A modal, drawer or overlay owns the keys, unless they come from the canvas itself.
    if (
      e.key === " " &&
      isBlockingSurfaceOpen() &&
      !(e.target instanceof Node && this.stage?.container().contains(e.target))
    ) {
      return;
    }
    if (e.key === " " && this.activeTool?.name !== "HAND") {
      this.previousTool = this.activeTool;
      this.activeTool = this.tools.HAND;
    }
  };

  private onDocumentKeyUp = (e: KeyboardEvent) => {
    if (e.key === " ") this.releaseTemporaryPan();
  };

  /** Leave the temporary Space-to-pan hand tool (also when the key-up was never delivered). */
  releaseTemporaryPan = () => {
    if (this.previousTool !== undefined) {
      this.activeTool = this.previousTool;
      this.previousTool = undefined;
    }
  };

  private findNodeById = (container: Konva.Container, id: string): Konva.Node | undefined => {
    const idKey = String(id);
    const children = container.getChildren();
    for (const child of children) {
      const attrsId = (child as Konva.Node).attrs?.id;
      if (String(child.id()) === idKey || (attrsId != null && String(attrsId) === idKey)) {
        return child;
      }
      if (child instanceof Konva.Container) {
        const found = this.findNodeById(child, idKey);
        if (found) return found;
      }
    }
    return undefined;
  };

  /**
   * Initialise an instance of Cognite Ornate
   * @param options Several initialisation options
   */
  constructor(options: CogniteOrnateOptions) {
    const host = document.querySelector(options.container) as HTMLDivElement;
    this.layers = { ...this.layers, ...(options.layers || {}) };
    if (!host) {
      throw new Error("ORNATE: Failed to get HTML element to attach to");
    }
    this.host = host;

    // Setup stage
    this.stage = new Konva.Stage({
      container: this.host,
      width: host.clientWidth,
      height: host.clientHeight,
      scale: { x: 1, y: 1 },
    });
    // Focusable (0 keeps the natural tab order); outline is removed in style.css.
    this.stage.container().tabIndex = 0;
    this.stage.container().classList.add("ornate-canvas-host");

    // Add background layer
    renderBackgroundIntoLayer(this.layers.background);

    // Make responsive
    this.fitStageIntoParentContainer();
    const throttledResizeHandler = throttle(() => {
      this.fitStageIntoParentContainer();
    }, 25);
    this.resizeObserver = new ResizeObserver(throttledResizeHandler);
    this.resizeObserver.observe(this.host);

    // Add layers to stage
    const layers = Object.values(this.layers);
    layers.forEach((layer) => {
      this.stage.add(layer);
    });

    // Initialize mouse events
    this.interactionHandler = new OrnateInteractions(this);

    this.transformer = new OrnateTransformer(this);
    this.layers.top.add(this.transformer);

    this.readOnly = options.readOnly ?? false;
    this.history.rebase();
    this.activeTool = this.tools[options.defaultTool || "HAND"];
    // Capture phase: React ancestors that stopPropagation on keydown must not swallow space-to-pan.
    document.addEventListener("keydown", this.onDocumentKeyDown, true);
    document.addEventListener("keyup", this.onDocumentKeyUp, true);
  }

  setReadOnly = (readOnly: boolean) => {
    this.readOnly = readOnly;
    this.history.refresh();
    if (readOnly && this.activeTool?.name !== "HAND" && this.activeTool?.name !== "SELECT") {
      this.setActiveTool("SELECT");
    }
  };

  public isGestureActive(): boolean {
    return this.interactionHandler?.isGestureActive() ?? false;
  }

  destroy() {
    this.history.destroy();
    this.disableViewportCulling();
    document.removeEventListener("keydown", this.onDocumentKeyDown, true);
    document.removeEventListener("keyup", this.onDocumentKeyUp, true);
    this.interactionHandler?.destroy();
    this.transformer?.destroy();
    this.resizeObserver?.disconnect();
    this.stage.destroy();
    // After the stage: destroying it destroys every sheet, and each sheet parks its raster.
    clearParkedRasters();
  }

  public enableViewportCulling(): void {
    if (this._cullingEnabled) return;
    this._cullingEnabled = true;

    const runCull = () => {
      const scale = this.stage.scaleX();
      const sx = this.stage.x();
      const sy = this.stage.y();
      const sw = this.stage.width();
      const sh = this.stage.height();
      // Viewport in unscaled stage coords + 15% buffer
      const vx = -sx / scale;
      const vy = -sy / scale;
      const vw = sw / scale;
      const vh = sh / scale;
      const buf = 0.15;
      const vL = vx - vw * buf;
      const vT = vy - vh * buf;
      const vR = vx + vw * (1 + buf);
      const vB = vy + vh * (1 + buf);
      const inView = (x: number, y: number, w: number, h: number) =>
        x < vR && x + w > vL && y < vB && y + h > vT;

      const visibleFileUrls: VisibleFileUrlNode[] = [];
      const viewportRect = { x: vL, y: vT, w: vR - vL, h: vB - vT };

      // Cull pdfContentGroup — FILE_URL group anchor is NEVER touched
      this.layers.main.find(".pdf-content").forEach((node) => {
        const parent = node.getParent();
        if (!parent || parent.attrs?.type !== "FILE_URL") return;
        if (isUserHidden(node)) return;
        const show = inView(parent.x(), parent.y(), parent.width(), parent.height());
        if (node.visible() !== show) node.visible(show);
        if (show) {
          visibleFileUrls.push({
            id: parent.id(),
            x: parent.x(),
            y: parent.y(),
            w: parent.width(),
            h: parent.height(),
          });
        }
      });

      debouncedUpdateFileUrlRasters(scale, visibleFileUrls, viewportRect);

      // Cull individual top-level .drawing shapes NOT inside FILE_URL groups.
      // Skip when count is huge — getClientRect per node blocks the main thread on pan.
      const drawingNodes = this.layers.main.find(".drawing");
      if (drawingNodes.length <= 2000) {
        drawingNodes.forEach((node) => {
          const p = node.getParent();
          if (p?.attrs?.type === "FILE_URL" || p?.attrs?.name === "FILE_URL") return;
          if (node instanceof Konva.Group) return;
          if (isUserHidden(node)) return;
          const r = node.getClientRect({ relativeTo: this.layers.main });
          const show = inView(r.x, r.y, r.width, r.height);
          if (node.visible() !== show) node.visible(show);
        });
      }

      this.layers.main.batchDraw();
    };

    const throttled = throttle(runCull, 300, { leading: false, trailing: true });
    this._cullingHandler = throttled;
    // `dragend` too: the last throttled run can precede the final position by up to 300 ms.
    this.stage.on("dragmove.culling dragend.culling wheel.culling", throttled);
    this.stage.on("zoomed.culling", runCull); // zoomed fires once — no throttle needed
    this.stage.on("fileUrlRasterReady.culling", throttled);
    runCull();
  }

  public disableViewportCulling(): void {
    if (!this._cullingEnabled) return;
    this._cullingEnabled = false;
    cancelDebouncedFileUrlRasterUpdates();

    if (this._cullingHandler) {
      this.stage.off("dragmove.culling dragend.culling wheel.culling", this._cullingHandler);
      this.stage.off("fileUrlRasterReady.culling", this._cullingHandler);
      this._cullingHandler = null;
    }
    this.stage.off("zoomed.culling");

    // Restore all .pdf-content and .drawing shapes to visible
    this.layers.main.find(".pdf-content").forEach((node) => {
      if (!isUserHidden(node) && node.visible() !== true) node.visible(true);
    });
    this.layers.main.find(".drawing").forEach((node) => {
      if (!isUserHidden(node) && node.visible() !== true) node.visible(true);
    });

    this.layers.main.batchDraw();
  }

  updateDefaultStyleAttribute = (
    id: string,
    style: Pick<OrnateShapeConfig, "fill" | "stroke">
  ): void => {
    if (this.defaultStyleAttributesByOrnateShapeId === undefined) {
      return;
    }
    // Replace the map instead of writing into it: it is often the blueprint state's own (frozen)
    // object, and a throw here used to abort the style edit before the bar could refresh.
    this.defaultStyleAttributesByOrnateShapeId = {
      ...this.defaultStyleAttributesByOrnateShapeId,
      [id]: {
        ...this.defaultStyleAttributesByOrnateShapeId[id],
        fill: style.fill as string | undefined,
        stroke: style.stroke as string | undefined,
      },
    };
  };

  /**
   * Sets the currently active tool
   */
  setActiveTool = (tool: ToolType) => {
    if (this.readOnly && tool !== "HAND" && tool !== "SELECT") {
      return;
    }
    if (this.activeTool?.onDestroy) {
      this.activeTool.onDestroy();
    }
    this.activeTool = this.tools[tool];
  };
  /**
   * Resizes stage to fit the container its in
   */
  fitStageIntoParentContainer = () => {
    const containerWidth = this.host.parentElement!.offsetWidth;
    const containerHeight = this.host.parentElement!.offsetHeight;

    this.stage.width(containerWidth);
    this.stage.height(containerHeight);
  };

  /** The `drawings-<fileId>` group that holds the drawings on a document, created on first use. */
  public getOrCreateDrawingWrapper(fileId: string, layer = this.layers.main) {
    if (!this.groups[fileId]) {
      this.groups[fileId] = new Konva.Group({
        id: drawingWrapperId(fileId),
        type: "GROUP",
        wrapsFileId: fileId,
      });
      layer.add(this.groups[fileId]);
    }
    return this.groups[fileId];
  }

  /**
   * Adds any shape to the shape canvas
   *
   * @example
   * ornate.add(new Ornate.Rect(), new Ornate.Shape())
   *
   * @param shapes Shapes to add to the canvas
   * @param layer Layer to add shapes to
   */
  public addShape(shapes: Shape<OrnateShapeConfig>[], layer = "main") {
    if (shapes.length === 0) return;
    const nodes = shapes.map((shape) => shape.shape);
    const selectedLayer = this.layers[layer];
    if (!selectedLayer) {
      throw new Error(`Layer ${layer} does not exist`);
    }

    // Suspend hit-graph updates during bulk add to avoid per-node reflow.
    selectedLayer.listening(false);

    nodes.forEach((node) => {
      const { groupId: rawGroupId } = node.attrs;
      if (rawGroupId) {
        // `groupId` is normally the document's id; tools may also hand over the wrapper's own id.
        const groupId = this.resolveWrapperKey(String(rawGroupId));
        this.getOrCreateDrawingWrapper(groupId, selectedLayer).add(node);
      } else {
        selectedLayer.add(node);
      }
    });

    // Re-enable hit-graph and flush in a single draw call.
    selectedLayer.listening(true);
    selectedLayer.batchDraw();
  }

  /**
   * Serialized the current stage and returns a data structure that can be stored in a database
   */

  public export() {
    return Object.values(this.layers).flatMap((layer) => this.exportLayer(layer)) as OrnateExport;
  }

  /** Same data as {@link export}, grouped by the key each layer has in `this.layers`. */
  public exportByLayer(): Record<string, OrnateExport> {
    const out: Record<string, OrnateExport> = {};
    for (const [key, layer] of Object.entries(this.layers)) {
      out[key] = this.exportLayer(layer);
    }
    return out;
  }

  private exportLayer(layer: Konva.Layer): OrnateExport {
    return this.exportNodes(layer.children ?? []);
  }

  /**
   * Ids of nodes the last exports could not serialize. They are left out of the export, so the
   * save keeps their previously saved version instead of treating them as deleted.
   */
  private exportFailedIds = new Set<string>();

  /** Same ids as `takeExportFailedIds`, without clearing them (so a save still sees them). */
  public peekExportFailedIds(): string[] {
    return [...this.exportFailedIds];
  }

  /** Returns and clears the ids collected since the last call. */
  public takeExportFailedIds(): string[] {
    const ids = [...this.exportFailedIds];
    this.exportFailedIds.clear();
    return ids;
  }

  /** Serialize specific nodes exactly like `export()` does for the nodes of a layer. */
  public exportNodes(nodes: readonly Konva.Node[]): OrnateExport {
    return nodes
      .filter((c) => !c.attrs.preventSerialize && c.attrs.name !== TEXT_EDIT_BORDER_NAME)
      .flatMap((c) => {
        unsealNodeAttrsForKonvaExport(c);
        let object: ReturnType<Konva.Node["toObject"]>;
        try {
          object = c.toObject();
        } catch (err) {
          log.error("Could not serialize canvas node; leaving it out of this export", c.id(), err);
          if (c.id()) this.exportFailedIds.add(c.id());
          return [];
        }
        if (c.attrs.type === "FILE_URL") {
          // Clear dynamically-loaded image content — it will be re-fetched from CDF
          // at load time using fileReference. Storing Konva node instances here would
          // cause JSON.stringify circular-reference errors during save.
          object.children = [];
        }

        // Restore original attributes if they were stored before rule application. A shape wearing
        // a look saves the values it had before the look instead (`withoutLooks`).
        if (
          object.attrs?._originalAttrs &&
          object.attrs.type !== "TEXT" &&
          !object.attrs[SAVED_ATTRS]
        ) {
          const orig = object.attrs._originalAttrs;
          const { _originalAttrs: _dropOrig, expression: _dropExpr, ...persistable } = object.attrs;
          object.attrs = {
            ...persistable,
            fill: orig.fill,
            stroke: orig.stroke,
            strokeWidth: orig.strokeWidth,
            text: orig.text,
          };
        }

        // `visible` is runtime state (viewport culling, Show/hide) — never persisted.
        return stripRuntimeAttrs(withoutLooks(object));
      }) as OrnateExport;
  }

  /**
   * Import a saved OrnateExport object
   */
  public import(
    importData: OrnateExport,
    shapeSpecifics?: {
      fileUrl?: Partial<OrnateFileURLConfig>;
    }
  ) {
    // Older saves captured a culled / hidden `visible:false`; it is runtime state, load visible.
    const migrated = migrateLegacyDrawingWrappers(
      withoutTextEditBorders(importData),
      this.fileUrlIdsOnCanvas()
    );
    const shapes = migrated.map((d) => toKonva(stripRuntimeAttrs(d), shapeSpecifics));
    this.layers.main.add(...shapes);

    // Mirror addShape(): register tool drawing wrapper groups (any depth) so
    // ornate.groups[fileId] resolves after reload / nested DMS flatten paths.
    for (const node of shapes) {
      this.registerDrawingGroupWrappersRecursive(node);
    }
    // Imports are system changes (load / hydration) unless a user action commits first.
    this.history?.scheduleRebase();
  }

  /** Registry key (the document id) for an id that may be a wrapper's own id. */
  /** Ids of the documents currently on the canvas. */
  private fileUrlIdsOnCanvas(): string[] {
    return this.layers.main
      .getChildren()
      .filter((n) => n.attrs.type === "FILE_URL")
      .map((n) => String(n.id()));
  }

  private resolveWrapperKey(id: string): string {
    if (this.groups?.[id]) return id;
    for (const [key, group] of Object.entries(this.groups ?? {})) {
      if (String(group.id()) === id) return key;
    }
    return id;
  }

  /**
   * Walk a subtree and register Konva Groups with attrs.type === 'GROUP' (tool drawing wrappers).
   */
  private registerDrawingGroupWrappersRecursive(node: Konva.Node): void {
    if (node instanceof Konva.Group && node.attrs?.type === "GROUP") {
      const key = drawingWrapperKey(node);
      if (key) {
        this.groups[key] = node as Konva.Group;
      }
    }
    if (node instanceof Konva.Container) {
      for (const child of node.getChildren()) {
        this.registerDrawingGroupWrappersRecursive(child);
      }
    }
  }

  /**
   * Re-scan the main layer after live edits (e.g. explode to pages) so `groups` matches
   * nested GROUP wrappers; keeps tool overlays moving with FILE_URL drags.
   */
  public syncDrawingGroupRegistryFromMainLayer(): void {
    for (const child of this.layers.main.getChildren()) {
      this.registerDrawingGroupWrappersRecursive(child);
    }
  }

  /**
   * Diagram-linked rects use `parentFileId` === the FILE_URL Konva id. After "explode to pages",
   * survivors can still reference the removed multi-page group's id — the transformer then finds
   * `linkedCount: 0`. Remap each rect by its `pageNumber` to the new per-page FILE_URL id.
   */
  public remapDiagramLinkedParentFileIdsAfterExplode(
    oldParentFileId: string,
    newShapeIdsByPageOrder: string[]
  ): void {
    const pageToId = new Map<number, string>();
    newShapeIdsByPageOrder.forEach((id, i) => {
      pageToId.set(i + 1, id);
    });

    const visit = (node: Konva.Node) => {
      const pf = node.getAttr("parentFileId");
      if (pf !== undefined && pf !== null && String(pf) === String(oldParentFileId)) {
        const pn = Number(node.getAttr("pageNumber"));
        const page = Number.isFinite(pn) && pn >= 1 ? Math.floor(pn) : 1;
        const nextId = pageToId.get(page);
        if (nextId) {
          node.setAttr("parentFileId", nextId);
        }
      }
      if (node instanceof Konva.Container) {
        node.getChildren().forEach(visit);
      }
    };

    this.layers.main.getChildren().forEach(visit);
  }

  /**
   * TS-linked `.drawing` rects are added before FILE_URL groups can be appended later (explode,
   * page flip). Konva paints later siblings on top — PDF tiles then cover TS boxes. Move every
   * Raises diagram-linked `.drawing` shapes (those with `parentFileId` and/or
   * `parentAssetShapeId`) above FILE_URL groups on the main layer.
   *
   * When `parentFileId` is set, only raises rects tied to that FILE_URL (e.g. after one page's
   * `onAnnotationsLoad`).
   */
  public moveTimeseriesLinkedDrawingShapesToTop(parentFileId?: string): void {
    if (hasStampedZOrder(this.layers.main)) {
      // Arranged blueprint: only fix overlays that fell below their own document.
      raiseOverlaysAboveHosts(this.layers.main, parentFileId);
      return;
    }
    void this.moveTimeseriesLinkedDrawingShapesToTopChunked(parentFileId);
  }

  /**
   * Sort the main layer by persisted `zOrder` (single pass after the files-first import).
   * No-op for legacy blueprints without keys, so their order is never touched.
   */
  public sortByZOrder(): boolean {
    const changed = sortContainerByZOrder(this.layers.main);
    if (changed) this.layers.main.batchDraw();
    return changed;
  }

  /** Raise a new overlay to the top of its document's band (legacy: top of the layer). */
  public moveOverlayToBandTop(node: Konva.Node): void {
    moveOverlayToBandTop(node);
  }

  private async moveTimeseriesLinkedDrawingShapesToTopChunked(
    parentFileId?: string
  ): Promise<void> {
    const targets: Konva.Node[] = [];
    this.layers.main.find(".drawing").forEach((node) => {
      const parentFile = node.getAttr("parentFileId");
      const parentAsset = node.getAttr("parentAssetShapeId");
      if (!parentFile && !parentAsset) return;
      if (parentFileId !== undefined && String(parentFile ?? "") !== String(parentFileId)) {
        return;
      }
      targets.push(node);
    });
    const CHUNK = 100;
    for (let i = 0; i < targets.length; i += CHUNK) {
      for (const n of targets.slice(i, i + CHUNK)) {
        n.moveToTop();
      }
      if (i + CHUNK < targets.length) {
        await new Promise<void>((resolve) => setTimeout(resolve, 0));
      }
    }
    this.layers.main.batchDraw();
  }

  /**
   * Load a saved import, clearing all previous data
   */
  public load(
    importData: OrnateExport,
    shapeSpecifics?: {
      fileUrl?: Partial<OrnateFileURLConfig>;
    }
  ) {
    this.reset();
    this.import(importData, shapeSpecifics);
  }

  /**
   * Same as {@link load} but skips reset/import when top-level drawable IDs already match.
   * Callers should still avoid unnecessary invocations (e.g. when server snapshot is unchanged)
   * so dynamically added shapes (e.g. annotation rects) are not wiped by a redundant reload.
   */
  public loadIfNeeded(
    rawImportData: OrnateExport,
    shapeSpecifics?: {
      fileUrl?: Partial<OrnateFileURLConfig>;
    }
  ) {
    const importData = migrateLegacyDrawingWrappers(
      withoutTextEditBorders(rawImportData),
      this.fileUrlIdsOnCanvas()
    );
    const incomingIds = new Set(
      importData
        .map((d) => d.attrs?.id)
        .filter((id): id is string => typeof id === "string" && id.length > 0)
    );

    const existingIds = new Set(
      this.layers.main
        .getChildren()
        .filter((c) => !c.attrs.preventSerialize)
        .map((c) => String(c.id()))
        .filter((id) => id.length > 0)
    );

    const fileUrlShapes = importData.filter((d) => d.attrs?.type === "FILE_URL");
    const allDrawableIdsPresent =
      incomingIds.size > 0 && [...incomingIds].every((id) => existingIds.has(id));
    const fileUrlsHydrated = fileUrlShapesFullyHydratedOnCanvas(this.layers.main, fileUrlShapes);

    // Skip when every drawable id exists and FILE_URL tiles have fetched PDF pixels.
    // Id-only match is insufficient: export clears FILE_URL children before save.
    if (allDrawableIdsPresent && fileUrlsHydrated) {
      return;
    }

    if (allDrawableIdsPresent && !fileUrlsHydrated) {
      this.importFileUrlShapesNeedingHydration(fileUrlShapes, shapeSpecifics);
      return;
    }

    this.load(importData, shapeSpecifics);
  }

  /**
   * Re-import FILE_URL shapes whose Konva groups exist but lack `pdf-content` (empty shells).
   * Does not reset the canvas — preserves annotation rects and other drawables.
   */
  public importFileUrlShapesNeedingHydration(
    fileUrlShapes: OrnateExport,
    shapeSpecifics?: {
      fileUrl?: Partial<OrnateFileURLConfig>;
    }
  ): number {
    const toImport = fileUrlShapes.filter((d) => {
      const id = d.attrs?.id;
      if (typeof id !== "string" || id.length === 0) {
        return true;
      }
      const existing = this.layers.main.findOne(`#${id}`);
      if (existing && isFileUrlLoadInFlight(existing)) {
        // Still loading (e.g. restored by undo): rebuilding it would throw that work away.
        return false;
      }
      return !existing || !fileUrlNodeHasPdfContent(existing);
    });

    // Remember where each empty shell sat so the re-imported group keeps its stacking position.
    const indexById = new Map<string, number>();
    for (const d of toImport) {
      const id = d.attrs?.id;
      if (typeof id !== "string" || id.length === 0) {
        continue;
      }
      const existing = this.layers.main.findOne(`#${id}`);
      if (existing) {
        indexById.set(id, existing.zIndex());
        existing.destroy();
      }
    }

    if (toImport.length > 0) {
      const endReimportSpan = perfSpan("hydration:reimport");
      this.import(toImport, shapeSpecifics);
      for (const [id, index] of indexById) {
        const reimported = this.layers.main.findOne(`#${id}`);
        if (reimported && reimported.zIndex() !== index) {
          reimported.zIndex(Math.min(index, this.layers.main.getChildren().length - 1));
        }
      }
      // Re-imported FILE_URL groups land above persisted annotation rects — restore z-order.
      this.moveTimeseriesLinkedDrawingShapesToTop();
      endReimportSpan();
    }
    return toImport.length;
  }

  /**
   * Resets all layers and reinitialised
   */
  public reset() {
    Object.values(this.layers).forEach((layer) => layer.removeChildren());
    this.groups = {};
    renderBackgroundIntoLayer(this.layers.background);
    this.transformer.setSelectedNodes([]);
    this.stage.fire(this.RESET_SELECTION_EVENT);
    this.layers.top.add(this.transformer);
    this.history?.barrier();
  }

  /**
   * Base zoom function to zoom the stage to the center of a set of x and y coordinates
   * @param location specifies the center of the location to zoom to
   * @param scale
   * @param duration
   */
  zoomTo(location: { x: number; y: number }, options?: OrnateZoomOptions) {
    const { duration = 0.35 } = options || {};
    let { scale = 1 } = options || {};
    const deltaX = this.stage.width() / 2;
    const deltaY = this.stage.height() / 2;
    if (Number.isNaN(scale)) {
      scale = 1;
    }
    const x = scale * location.x + deltaX;
    const y = scale * location.y + deltaY;
    if (duration <= 0) {
      this.stage.scale({ x: scale, y: scale });
      this.stage.position({ x, y });
      this.stage.batchDraw();
      this.stage.fire("zoomed");
      return;
    }
    const tween = new Konva.Tween({
      duration,
      easing: Konva.Easings.EaseInOut,
      node: this.stage,
      scaleX: scale,
      scaleY: scale,
      x,
      y,
    });
    tween.onFinish = () => {
      tween.destroy();
      this.stage.fire("zoomed");
    };

    tween.play();
  }

  /**
   * Zoom to a specific node within the stage
   * @param node which node to zoom to
   */
  zoomToNode(node: Konva.Node, options?: OrnateZoomOptions) {
    const rect = resolveOrnateZoomRect(node, this.stage);
    const rawScale = Math.min(this.stage.width() / rect.width, this.stage.height() / rect.height);
    const fitScale = Math.min(
      Math.max(rawScale, this.constants.SCALE_MIN),
      this.constants.SCALE_MAX
    );
    const scale = options?.scale ?? fitScale;
    const location = zoomStageLocationForRect(
      rect,
      { width: this.stage.width(), height: this.stage.height() },
      scale,
      options?.anchor ?? "center",
      options?.padding ?? 48
    );

    this.zoomTo(location, { scale, duration: options?.duration });
  }

  /**
   * Center the view on every placed sheet and zoom so they all fit, never above 100%.
   * Without sheets, fits the other top-level shapes; an empty canvas gets the fresh-stage view.
   */
  zoomToFitContent(options?: { duration?: number; padding?: number }) {
    const { duration, padding = 48 } = options || {};
    const viewport = { width: this.stage.width(), height: this.stage.height() };
    const children = this.layers.main.getChildren().filter((c) => !c.attrs.preventSerialize);
    const sheets = children.filter((c) => c.attrs?.type === "FILE_URL");
    // Sheet group geometry, not getClientRect: culling may have hidden a sheet's pdf-content.
    const rects: ZoomRect[] =
      sheets.length > 0
        ? sheets.map((s) => ({
            x: s.x(),
            y: s.y(),
            width: s.width() * s.scaleX(),
            height: s.height() * s.scaleY(),
          }))
        : children
            // eslint-disable-next-line @typescript-eslint/ban-ts-comment
            // @ts-ignore - relativeTo accepts stage
            .map((c) => c.getClientRect({ relativeTo: this.stage, skipShadow: true }))
            .filter((r) => r.width > 0 || r.height > 0);

    const bounds = unionZoomRects(rects);
    if (!bounds) {
      // Same view as a fresh stage: origin at the top-left corner, 100%.
      this.zoomTo({ x: -viewport.width / 2, y: -viewport.height / 2 }, { scale: 1, duration });
      return;
    }
    const scale = fitScaleForRect(bounds, viewport, padding, this.constants.SCALE_MIN, 1);
    const location = zoomStageLocationForRect(bounds, viewport, scale, "center");
    this.zoomTo(location, { scale, duration });
  }

  /**
   * Zoom to a node with a specific ID
   * @param id id of shape to zoom to
   */
  zoomToID(id: string, options?: OrnateZoomOptions) {
    const node = this.findNodeById(this.stage, id);
    if (!node) {
      log.warn(`Tried zooming to ${id} but could not find node with this ID`);
      return;
    }
    this.zoomToNode(node, options);
  }

  public getNodeById = (id: string, options?: { silent?: boolean }) => {
    const node = this.findNodeById(this.stage, id);
    if (!node && !options?.silent) {
      log.warn(`Couldn't find node with id ${id}`);
      return;
    }
    return node;
  };

  /**
   * Download files currently existing inside of the workspace
   */
  download = async (fileName = "document") => {
    // pdf-lib is loaded on demand (not on the initial bundle) — this is a user-triggered
    // export action, not part of app boot. See never-blank design, Layer 1.
    const { PDFDocument } = await import("pdf-lib");
    const pdf = await PDFDocument.create();
    const documentNodes = this.layers.main.find(".FILE_URL");
    const tempPosition = { ...this.stage.position() };
    const tempScale = { ...this.stage.scale() };
    this.stage.x(0);
    this.stage.y(0);
    this.stage.scaleX(1);
    this.stage.scaleY(1);

    const annotatedPIDs = documentNodes.map(async (node) => {
      const dataURL = this.stage.toDataURL({
        x: node.x(),
        y: node.y(),
        width: node.width(),
        height: node.height(),
      });

      const layer = await pdf.embedPng(dataURL);
      const page = pdf.addPage([node.width(), node.height()]);

      page.drawImage(layer, {
        x: 0,
        y: 0,
        width: node.width(),
        height: node.height(),
      });
    });

    await Promise.all(annotatedPIDs);

    const pdfBytes = await pdf.saveAsBase64({ dataUri: true });

    this.stage.x(tempPosition.x);
    this.stage.y(tempPosition.y);
    this.stage.scaleX(tempScale.x || 1);
    this.stage.scaleY(tempScale.y || 1);

    // To do: replace the file name with the workspace name
    downloadURL(pdfBytes, `${fileName}.pdf`);
  };

  SAVE_EVENT = "save-event";

  /** Fired on `reset()` so React can clear Recoil selection even if ContextMenu is not mounted. */
  RESET_SELECTION_EVENT = "ornate-reset-selection";

  /**
   * Emits a save request.
   *
   * - `history: "<label>"` records the change since the last baseline as one undo step. Every
   *   user-initiated mutation must pass a label (use the same label as the toolbar/menu name).
   * - Without a label the save is a system save (hydration, rules, autosave): the baseline is
   *   re-synced so it is never undoable. `source: "history"` is used by undo/redo itself.
   */
  emitSaveEvent(options?: SaveEventOptions) {
    if (options?.history) {
      this.history.commit(options.history);
    } else if (options?.source !== "history") {
      this.history.scheduleRebase();
    }
    // Konva mutates the event object (target/type), so hand it a copy.
    this.stage.fire(this.SAVE_EVENT, options ? { ...options } : undefined);
  }
}
