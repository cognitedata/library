import Konva from "konva";
import { v4 as uuid } from "uuid";

import type { OrnateShapeConfig } from "..";
import { Shape } from "..";

import type { InstanceReference } from "@/utils/cdf/instance-reference";
import { createLogger } from "@/utils/logger";
import { perfSpan } from "@/utils/perf";
import { setZIndexClamped } from "../../utils/z-index";
import { isDiagramDisplayAnnotation } from "./annotation-filters";
import { withFileUrlLoadSlot } from "./file-url-load-slot";
import {
  type ViewportWorldRect,
  registerFileUrlRasterController,
  unregisterFileUrlRasterController,
} from "./file-url-raster";
import {
  type ParkedRasterEntry,
  buildParkedRasterKey,
  parkRaster,
  takeParkedRaster,
} from "./parked-raster-cache";
import {
  getRasterImageDimensions,
  pdfRegionToImage,
  pdfToImage,
  releaseOwnedPdfDocument,
} from "./pdf-to-image";
import {
  RASTER_CONFIG,
  clampRasterWidth,
  computeDetailRasterWidth,
  getEffectiveDpr,
  initialCapForBackgroundFileCount,
  isWholePageCrispSaturated,
  shouldRerenderRaster,
} from "./raster-config";
import type { OrnateFileAnnotation } from "./types";

const log = createLogger("file-url");

// Global toast notification function - will be set by the application
let globalShowToast:
  | ((toast: {
      title: string;
      message: string;
      variant: "error" | "success" | "info" | "warning";
      fileName?: string;
      duration?: number;
    }) => void)
  | null = null;

export const setFileErrorHandler = (handler: typeof globalShowToast) => {
  globalShowToast = handler;
};

export type FileDownloadPayload = string | ArrayBuffer;

type AnnotationFollowUp = () => Promise<void>;

type AnnotationLoadOptions = {
  acceptStaleAnnotations?: boolean;
  /** Annotations kept from before the sheet was deleted; used instead of fetching. */
  preloaded?: OrnateFileAnnotation[];
};

const fileUrlByGroup = new WeakMap<Konva.Node, FileURL>();
const fileUrlLoadsInFlight = new WeakSet<Konva.Node>();
const pinning = new WeakSet<Konva.Node>();

export function pinDisplayedVersion(node: Konva.Node, version: string, copy: InstanceReference) {
  pinning.add(node);
  try {
    node.setAttrs({ sheetSourceVersion: version, sheetCopyReference: copy });
  } finally {
    pinning.delete(node);
  }
}

function fileUrlGroupsIn(node: Konva.Node): Konva.Node[] {
  if (node.attrs?.type === "FILE_URL") return [node];
  if (node instanceof Konva.Container) {
    return node.find((n: Konva.Node) => n.attrs?.type === "FILE_URL");
  }
  return [];
}

/**
 * Keep the raster (and annotations) of sheets inside `node` when it is destroyed, so undo can
 * bring them back without a download. Call right before a user delete (or undo/redo) destroys
 * `node`; any other destroy disposes the raster and leaves the parked sheets alone.
 */
export function markFileUrlForUndo(node: Konva.Node): void {
  for (const group of fileUrlGroupsIn(node)) {
    fileUrlByGroup.get(group)?.markForUndo();
  }
}

/** True while the sheet's page content is still being loaded (it has no `pdf-content` yet). */
export function isFileUrlLoadInFlight(node: Konva.Node): boolean {
  return fileUrlLoadsInFlight.has(node);
}

const ATTACH_RETRY_FRAMES = 5;
const ATTACH_FRAME_FALLBACK_MS = 32;

const nextFrame = (): Promise<void> =>
  new Promise((resolve) => {
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      resolve();
    };
    // Background tabs pause animation frames; the timer keeps the wait bounded.
    if (typeof requestAnimationFrame === "function") requestAnimationFrame(finish);
    setTimeout(finish, ATTACH_FRAME_FALLBACK_MS);
  });

/** Undo builds a sheet before adding it to its parent; wait for that before mounting. */
async function waitUntilAttached(group: Konva.Group, isDestroyed: () => boolean): Promise<boolean> {
  await Promise.resolve();
  for (let frame = 0; !group.getLayer(); frame++) {
    if (isDestroyed() || frame >= ATTACH_RETRY_FRAMES) return false;
    await nextFrame();
  }
  return !isDestroyed();
}

export type OrnateFileURLConfig = OrnateShapeConfig & {
  fileReference?: InstanceReference;
  sheetCopyReference?: InstanceReference;
  sheetSourceVersion?: string;
  fileId?: number;
  fileName?: string;
  pageNumber?: number;
  shouldCenterOnDoubleClick?: boolean;
  zoomAfterLoad?: boolean;
  loadAnnotations?: boolean;
  getURLFunc: (config: OrnateFileURLConfig) => Promise<FileDownloadPayload>;
  onLoadListeners?: ((shape: FileURL) => void)[];
  onErrorListeners?: ((shape: FileURL, error: Error) => void)[];
  getAnnotationsFunc?: (config: OrnateFileURLConfig) => Promise<OrnateFileAnnotation[]>;
  onAnnotationsLoad?: (
    annotations: OrnateFileAnnotation[],
    annotationShapes: Konva.Rect[],
    fileId?: string
  ) => void;
  onAnnotationClick?: (annotation: OrnateFileAnnotation, shape: Konva.Rect) => void;
  mimeType?: string;
  /** Cap for fast first-load raster width — lower when many background files load together. */
  initialCap?: number;
  /** @deprecated Use initialCap — kept for BlueprintPage hydration. */
  minDocSize?: number;
  /** Skip CDF annotation fetch + canvas mutation when server hydrate already imported drawing rects. */
  skipAnnotationsOnLoad?: boolean;
  /** Accept annotation cache entries older than standard TTL (up to 30 min on parked raster hit). */
  acceptStaleAnnotations?: boolean;
  /** Custom max stale age in milliseconds for annotation cache. */
  maxAnnotationStaleMs?: number;
};

const toDataUrl = (data: FileDownloadPayload, mimeType = "image/png"): Promise<string> => {
  if (data instanceof ArrayBuffer) {
    return new Promise((res) => {
      const reader = new FileReader();
      reader.onloadend = () => {
        res(reader.result as string);
      };
      reader.readAsDataURL(new Blob([data], { type: mimeType }));
    });
  }

  return new Promise((res) => {
    const xhr = new XMLHttpRequest();
    xhr.onload = () => {
      const reader = new FileReader();
      reader.onloadend = () => {
        res(reader.result as string);
      };
      reader.readAsDataURL(xhr.response);
    };
    xhr.open("GET", data);
    xhr.responseType = "blob";
    xhr.send();
  });
};

export class FileURL extends Shape<OrnateFileURLConfig> {
  private pdfSource: FileDownloadPayload | null = null;
  private currentRasterWidth = 0;
  private kBaseImage: Konva.Image | null = null;
  private pdfContentGroup: Konva.Group | null = null;
  private detailImage: Konva.Image | null = null;
  private detailImageSource: CanvasImageSource | null = null;
  private detailGeneration = 0;
  private detailRegionDisplay: {
    x: number;
    y: number;
    w: number;
    h: number;
  } | null = null;
  private pageUnscaledW = 0;
  private pageUnscaledH = 0;
  private displayLayoutW = 0;
  private displayLayoutH = 0;
  private renderGeneration = 0;
  private pendingRenderTarget: number | null = null;
  private currentImageSource: CanvasImageSource | null = null;
  private destroyed = false;
  private parkOnDestroy = false;
  private lastLoadedAnnotations: OrnateFileAnnotation[] | undefined;

  public isDestroyed = (): boolean => this.destroyed;

  markForUndo = (): void => {
    this.parkOnDestroy = true;
  };

  constructor(config: OrnateFileURLConfig) {
    super(config);
    const id = config.id || uuid();
    const group = new Konva.Group({
      ...config,
      type: "FILE_URL",
      name: "FILE_URL",
      draggable: false,
      id,
    });

    const origDestroy = group.destroy.bind(group);
    group.destroy = () => {
      this.onDestroy();
      return origDestroy();
    };

    this.shape = group;
    fileUrlByGroup.set(group, this);
    let queued = false;
    group.on("sheetCopyReferenceChange sheetSourceVersionChange", () => {
      if (pinning.has(group)) {
        this.config = {
          ...this.config,
          sheetSourceVersion: group.attrs.sheetSourceVersion,
          sheetCopyReference: group.attrs.sheetCopyReference,
        };
        return;
      }
      if (queued) return;
      queued = true;
      queueMicrotask(() => {
        queued = false;
        void this.refreshCopyRaster(group).catch((error) =>
          log.warn("Refreshing sheet raster failed", error)
        );
      });
    });

    this.loadFileIntoGroup(group);
  }

  private parkKey = (): string | undefined => {
    const mimeType = this.config.mimeType ?? "pdf";
    const fileRef = this.config.sheetCopyReference ?? this.config.fileReference;
    if (!mimeType.includes("pdf") || !fileRef?.space || !fileRef?.externalId) return undefined;
    return buildParkedRasterKey(fileRef.space, fileRef.externalId, this.config.pageNumber ?? 1);
  };

  private copyGeneration = 0;
  private copyRasterPending = false;
  private async refreshCopyRaster(group: Konva.Group) {
    const generation = ++this.copyGeneration;
    if (this.destroyed) return;
    this.config = {
      ...this.config,
      fileReference: group.attrs.fileReference,
      sheetCopyReference: group.attrs.sheetCopyReference,
      sheetSourceVersion: group.attrs.sheetSourceVersion,
      fileName: group.attrs.fileName,
    };
    if (!this.kBaseImage) return;
    this.copyRasterPending = true;
    const config = this.config;
    const payload = await config.getURLFunc(config);
    if (this.destroyed || generation !== this.copyGeneration) return;
    const page = await this.getBase64(payload);
    let image = page.image;
    if (!image && page.base64) {
      const element = new Image();
      element.src = page.base64;
      await element.decode();
      image = element;
    }
    if (!image) return;
    if (this.destroyed || generation !== this.copyGeneration) {
      if (typeof ImageBitmap !== "undefined" && image instanceof ImageBitmap) image.close();
      return;
    }
    this.renderGeneration++;
    this.pendingRenderTarget = null;
    this.detailGeneration++;
    this.hideDetail();
    this.disposeCurrentImageSource();
    this.lastLoadedAnnotations = undefined;
    this.pdfSource = payload;
    this.copyRasterPending = false;
    this.pageUnscaledW = page.unscaledPageWidth ?? 0;
    this.pageUnscaledH = page.unscaledPageHeight ?? 0;
    this.currentImageSource = image;
    this.currentRasterWidth = page.rasterWidth ?? getRasterImageDimensions(image).width;
    this.kBaseImage.image(image);
    if (page.pdfMaxPages) group.setAttr("PDFMaxPages", page.pdfMaxPages);
    group
      .findOne<Konva.Text>("Text")
      ?.text(config.fileName ?? config.fileReference?.externalId ?? "");
    group.getLayer()?.batchDraw();
  }

  private onDestroy = (): void => {
    if (this.destroyed) return;
    this.destroyed = true;

    const shapeId = (this.shape as Konva.Group)?.id() || this.config.id;
    if (shapeId) {
      unregisterFileUrlRasterController(shapeId);
    }

    this.hideDetail();

    const key = this.parkKey();
    if (
      this.parkOnDestroy &&
      !this.copyRasterPending &&
      key &&
      this.currentImageSource &&
      this.kBaseImage
    ) {
      const dims = getRasterImageDimensions(this.currentImageSource);
      const pdfMaxPages = (this.shape as Konva.Group)?.getAttr("PDFMaxPages") as number | undefined;

      parkRaster(key, {
        image: this.currentImageSource,
        rasterWidth: this.currentRasterWidth || dims.width,
        rasterHeight: dims.height,
        pageUnscaledW: this.pageUnscaledW,
        pageUnscaledH: this.pageUnscaledH,
        pdfMaxPages,
        annotations: this.lastLoadedAnnotations,
      });

      // Null currentImageSource so disposeCurrentImageSource can never close the parked bitmap
      this.currentImageSource = null;
    } else {
      this.disposeCurrentImageSource();
    }
  };

  private settleDetachedLoad = () => {
    const { onLoadListeners, onAnnotationsLoad } = this.config;
    if (onLoadListeners && onLoadListeners.length > 0) {
      onLoadListeners.forEach((onLoad) => {
        if (onLoad && typeof onLoad === "function") {
          onLoad(this);
        }
      });
    }
    if (onAnnotationsLoad) {
      onAnnotationsLoad([], [], this.config.id);
    }
  };

  private disposeCurrentImageSource = (): void => {
    const image = this.currentImageSource;
    if (image && typeof ImageBitmap !== "undefined" && image instanceof ImageBitmap) {
      image.close();
    }
    this.currentImageSource = null;
  };

  private disposeDetailImageSource = (): void => {
    const image = this.detailImageSource;
    if (image && typeof ImageBitmap !== "undefined" && image instanceof ImageBitmap) {
      image.close();
    }
    this.detailImageSource = null;
  };

  private hideDetail = (): void => {
    if (this.detailImage) {
      this.detailImage.destroy();
      this.detailImage = null;
    }
    this.disposeDetailImageSource();
    this.detailRegionDisplay = null;
    this.pdfContentGroup?.getLayer()?.batchDraw();
  };

  hideDetailIfViewportEscaped = (viewport: ViewportWorldRect): void => {
    if (!this.detailRegionDisplay || !this.detailImage?.visible()) return;

    const group = this.shape as Konva.Group;
    const gx = group.x();
    const gy = group.y();
    const ix = Math.max(viewport.x, gx);
    const iy = Math.max(viewport.y, gy);
    const ir = Math.min(viewport.x + viewport.w, gx + this.displayLayoutW);
    const ib = Math.min(viewport.y + viewport.h, gy + this.displayLayoutH);
    const lw = ir - ix;
    const lh = ib - iy;
    if (lw <= 0 || lh <= 0) {
      this.hideDetail();
      return;
    }

    const viewL = ix - gx;
    const viewT = iy - gy;
    const viewR = viewL + lw;
    const viewB = viewT + lh;
    const pad = this.detailRegionDisplay;

    if (viewL < pad.x || viewT < pad.y || viewR > pad.x + pad.w || viewB > pad.y + pad.h) {
      this.hideDetail();
    }
  };

  private intersectViewportWithFile = (
    viewport: ViewportWorldRect
  ): { x: number; y: number; w: number; h: number } | null => {
    const group = this.shape as Konva.Group;
    const gx = group.x();
    const gy = group.y();
    const ix = Math.max(viewport.x, gx);
    const iy = Math.max(viewport.y, gy);
    const ir = Math.min(viewport.x + viewport.w, gx + this.displayLayoutW);
    const ib = Math.min(viewport.y + viewport.h, gy + this.displayLayoutH);
    const w = ir - ix;
    const h = ib - iy;
    if (w <= 0 || h <= 0) return null;
    return { x: ix - gx, y: iy - gy, w, h };
  };

  private padDisplayRegion = (
    region: { x: number; y: number; w: number; h: number },
    viewport: ViewportWorldRect
  ): { x: number; y: number; w: number; h: number } => {
    const padX = viewport.w * RASTER_CONFIG.DETAIL_PADDING_FRAC;
    const padY = viewport.h * RASTER_CONFIG.DETAIL_PADDING_FRAC;
    const x = Math.max(0, region.x - padX);
    const y = Math.max(0, region.y - padY);
    const r = Math.min(this.displayLayoutW, region.x + region.w + padX);
    const b = Math.min(this.displayLayoutH, region.y + region.h + padY);
    return { x, y, w: r - x, h: b - y };
  };

  renderDetailForViewport = async (
    viewport: ViewportWorldRect,
    stageScale: number
  ): Promise<void> => {
    if (
      !this.pdfSource ||
      !this.kBaseImage ||
      !this.pdfContentGroup ||
      !this.config.mimeType?.includes("pdf") ||
      this.pageUnscaledW <= 0 ||
      this.pageUnscaledH <= 0
    ) {
      return;
    }

    if (!isWholePageCrispSaturated(this.displayLayoutW, stageScale)) {
      this.hideDetail();
      return;
    }

    const visible = this.intersectViewportWithFile(viewport);
    if (!visible) {
      this.hideDetail();
      return;
    }

    const padded = this.padDisplayRegion(visible, viewport);
    if (padded.w >= this.displayLayoutW * 0.95 && padded.h >= this.displayLayoutH * 0.95) {
      this.hideDetail();
      return;
    }

    const targetRasterWidth = computeDetailRasterWidth(padded.w, stageScale);
    const scaleX = this.pageUnscaledW / this.displayLayoutW;
    const scaleY = this.pageUnscaledH / this.displayLayoutH;
    const regionUnscaled = {
      x: padded.x * scaleX,
      y: padded.y * scaleY,
      w: padded.w * scaleX,
      h: padded.h * scaleY,
    };

    const generation = ++this.detailGeneration;
    const { pageNumber = 1 } = this.config;

    try {
      const { image, injectedStyleEls, pdf } = await pdfRegionToImage(
        this.pdfSource,
        pageNumber,
        {
          regionUnscaled,
          targetRasterWidth,
          priority: "background",
        },
        "background"
      );

      if (pdf) {
        void releaseOwnedPdfDocument(pdf).then(() => {
          for (const el of injectedStyleEls) {
            el.remove();
          }
        });
      }

      if (this.destroyed) {
        if (typeof ImageBitmap !== "undefined" && image instanceof ImageBitmap) {
          image.close();
        }
        return;
      }

      if (generation !== this.detailGeneration) {
        if (typeof ImageBitmap !== "undefined" && image instanceof ImageBitmap) {
          image.close();
        }
        return;
      }

      this.disposeDetailImageSource();
      this.detailImageSource = image;
      this.detailRegionDisplay = padded;

      if (this.detailImage) {
        this.detailImage.destroy();
      }

      this.detailImage = new Konva.Image({
        image,
        x: padded.x,
        y: padded.y,
        width: padded.w,
        height: padded.h,
        name: "pdf-detail",
        listening: false,
        groupId: this.shape.id(),
        forceSelectGroup: true,
        preventSerialize: true,
      });
      this.pdfContentGroup.add(this.detailImage);
      setZIndexClamped(this.detailImage, 2);
      this.pdfContentGroup.getLayer()?.batchDraw();
    } catch (err) {
      log.warn("[FileURL] Detail overlay render failed", {
        shapeId: this.config.id,
        err,
      });
    }
  };

  private resolveInitialCap = (): number =>
    this.config.initialCap ?? this.config.minDocSize ?? initialCapForBackgroundFileCount(1);

  private computeInitialRasterTarget = (displayW?: number): number => {
    const initialCap = this.resolveInitialCap();
    if (displayW != null && displayW > 0) {
      const raw = displayW * getEffectiveDpr() * RASTER_CONFIG.QUALITY_FAST;
      return clampRasterWidth(Math.min(raw, initialCap), RASTER_CONFIG.MAX_RASTER_WIDTH);
    }
    return clampRasterWidth(initialCap, RASTER_CONFIG.MAX_RASTER_WIDTH);
  };

  private resolveDisplayDimensions = (
    group: Konva.Group
  ): {
    displayW: number;
    displayH: number;
    usePersistedLayout: boolean;
  } | null => {
    let restoredW = group.width();
    let restoredH = group.height();
    const cfgW = this.config.width;
    const cfgH = this.config.height;
    if (!(restoredW > 0.5) && typeof cfgW === "number" && cfgW > 0.5) {
      restoredW = cfgW;
    }
    if (!(restoredH > 0.5) && typeof cfgH === "number" && cfgH > 0.5) {
      restoredH = cfgH;
    }

    const usePersistedLayout =
      restoredW > 0.5 &&
      restoredH > 0.5 &&
      Number.isFinite(restoredW) &&
      Number.isFinite(restoredH);

    if (usePersistedLayout) {
      return {
        displayW: restoredW,
        displayH: restoredH,
        usePersistedLayout: true,
      };
    }
    return null;
  };

  private registerRasterController = (): void => {
    const shapeId = this.shape.id();
    if (!shapeId) return;

    registerFileUrlRasterController({
      shapeId,
      displayW: this.displayLayoutW,
      displayH: this.displayLayoutH,
      currentRasterWidth: this.currentRasterWidth,
      isPdf: Boolean(this.config.mimeType?.includes("pdf")),
      renderAtScale: (targetWidth, maxWidth) => this.renderAtScale(targetWidth, maxWidth),
      renderDetail: (viewport, stageScale) => this.renderDetailForViewport(viewport, stageScale),
      hideDetailIfViewportEscaped: (viewport) => this.hideDetailIfViewportEscaped(viewport),
    });
  };

  renderAtScale = async (targetRasterWidth: number, maxWidth?: number): Promise<void> => {
    if (!this.pdfSource || !this.kBaseImage || !this.config.mimeType?.includes("pdf")) {
      return;
    }

    const effectiveMax = maxWidth ?? RASTER_CONFIG.MAX_RASTER_WIDTH;
    if (!shouldRerenderRaster(this.currentRasterWidth, targetRasterWidth)) {
      return;
    }

    // A render toward a compatible target is already in flight for this shape — skip the
    // duplicate. Without this, cull + dwell call renderAtScale for every visible file each
    // frame; the single pdf-render slot + renderGeneration guard then cancel each in-flight
    // render before it commits, so currentRasterWidth never converges. The cull keeps seeing
    // shouldRerenderRaster()===true and pdf.js re-rasterizes (then discards) canvases forever,
    // churning off-heap canvas memory until the tab OOMs (worst with many files visible).
    if (
      this.pendingRenderTarget !== null &&
      !shouldRerenderRaster(this.pendingRenderTarget, targetRasterWidth)
    ) {
      return;
    }

    const generation = ++this.renderGeneration;
    this.pendingRenderTarget = targetRasterWidth;
    const { pageNumber = 1 } = this.config;

    try {
      const { image, rasterWidth, injectedStyleEls, pdf, unscaledPageWidth, unscaledPageHeight } =
        await pdfToImage(
          this.pdfSource,
          pageNumber,
          {
            targetRasterWidth,
            maxRasterWidth: effectiveMax,
            priority: "background",
          },
          "background"
        );

      if (pdf) {
        void releaseOwnedPdfDocument(pdf).then(() => {
          for (const el of injectedStyleEls) {
            el.remove();
          }
        });
      }

      if (this.destroyed) {
        if (typeof ImageBitmap !== "undefined" && image instanceof ImageBitmap) {
          image.close();
        }
        return;
      }

      if (generation !== this.renderGeneration) {
        if (typeof ImageBitmap !== "undefined" && image instanceof ImageBitmap) {
          image.close();
        }
        return;
      }

      this.disposeCurrentImageSource();
      this.hideDetail();
      this.currentImageSource = image;
      this.currentRasterWidth = rasterWidth;
      this.pageUnscaledW = unscaledPageWidth;
      this.pageUnscaledH = unscaledPageHeight;
      this.kBaseImage.image(image);
      this.kBaseImage.getLayer()?.batchDraw();
      this.registerRasterController();
    } catch (err) {
      log.warn("[FileURL] Raster upgrade failed", {
        shapeId: this.config.id,
        err,
      });
    } finally {
      // Only release the in-flight slot if we still own it. A newer render (which bumped
      // renderGeneration) owns pendingRenderTarget and will clear it when it settles.
      if (generation === this.renderGeneration) {
        this.pendingRenderTarget = null;
      }
    }
  };

  /** Mounts the page raster; returns the content group, or null when the load was settled. */
  private mountPdfContent = (
    group: Konva.Group,
    image: CanvasImageSource,
    rasterWidth: number,
    _rasterHeight: number,
    pdfMaxPages: number | undefined,
    displayW: number,
    displayH: number,
    usePersistedLayout: boolean
  ): Konva.Group | null => {
    // Destroyed mid-load still settles: BlueprintPage counts pending renders via onLoadListeners.
    if (this.destroyed) {
      if (typeof ImageBitmap !== "undefined" && image instanceof ImageBitmap) {
        image.close();
      }
      this.settleDetachedLoad();
      return null;
    }

    const layer = group.getLayer();
    if (!layer) {
      log.warn(
        "[FileURL] Image decoded but group is detached — settling load without mounting pdf-content"
      );
      if (typeof ImageBitmap !== "undefined" && image instanceof ImageBitmap) {
        image.close();
      }
      this.settleDetachedLoad();
      return null;
    }

    this.displayLayoutW = displayW;
    this.displayLayoutH = displayH;

    if (!usePersistedLayout) {
      group.width(displayW);
      group.height(displayH);
    }

    const pdfContentGroup = new Konva.Group({
      x: 0,
      y: 0,
      width: displayW,
      height: displayH,
      name: "pdf-content",
      groupId: group.id(),
      forceSelectGroup: true,
      preventSerialize: true,
    });

    const kBaseImage = new Konva.Image({
      image,
      width: displayW,
      height: displayH,
      stroke: "black",
      strokeWidth: 1,
      groupId: group.id(),
      forceSelectGroup: true,
      preventSerialize: true,
    });
    this.kBaseImage = kBaseImage;
    this.currentImageSource = image;
    this.currentRasterWidth = rasterWidth;
    this.registerRasterController();

    pdfContentGroup.add(kBaseImage);
    setZIndexClamped(kBaseImage, 1);

    const baseRect = new Konva.Rect({
      x: 0,
      y: 0,
      width: displayW,
      height: displayH,
      fill: "#E8E8E8",
      groupId: group.id(),
      forceSelectGroup: true,
      preventSerialize: true,
    });
    pdfContentGroup.add(baseRect);
    setZIndexClamped(baseRect, 0);

    group.add(pdfContentGroup);
    setZIndexClamped(pdfContentGroup, 0);
    this.pdfContentGroup = pdfContentGroup;

    group.setAttr("PDFCurrentPage", this.config.pageNumber ?? 1);
    group.setAttr("PDFMaxPages", pdfMaxPages);

    const fileName =
      this.config.fileName || this.config.fileReference?.externalId || "Unnamed File";
    const labelHeight = 40;
    const labelPadding = 4;
    const labelOffset = 20;

    const labelBg = new Konva.Rect({
      x: 0,
      y: -(labelHeight + labelOffset),
      width: displayW,
      height: labelHeight,
      fill: "transparent",
      stroke: "transparent",
      strokeWidth: 0,
      groupId: group.id(),
      forceSelectGroup: true,
      preventSerialize: true,
    });
    group.add(labelBg);
    setZIndexClamped(labelBg, 2);

    const labelText = new Konva.Text({
      x: labelPadding,
      y: -(labelHeight + labelOffset) + labelPadding,
      text: fileName,
      fontSize: 18,
      fontFamily: "'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif",
      fontWeight: "bold",
      fill: "#333333",
      width: displayW - labelPadding * 2,
      ellipsis: true,
      groupId: group.id(),
      forceSelectGroup: true,
      preventSerialize: true,
    });
    group.add(labelText);
    setZIndexClamped(labelText, 3);

    layer.batchDraw();

    const { onLoadListeners } = this.config;
    if (onLoadListeners && onLoadListeners.length > 0) {
      onLoadListeners.forEach((onLoad) => {
        if (onLoad && typeof onLoad === "function") {
          onLoad(this);
        }
      });
    }

    this.shape.getStage()?.fire("fileUrlRasterReady");
    return pdfContentGroup;
  };

  private annotationFollowUp = (
    container: Konva.Group | null,
    displayW: number,
    displayH: number,
    options?: AnnotationLoadOptions
  ): AnnotationFollowUp | undefined => {
    if (!container || !this.config.getAnnotationsFunc || this.config.skipAnnotationsOnLoad) {
      return undefined;
    }
    return () => this.loadAnnotationsIntoGroup(container, displayW, displayH, options);
  };

  getBase64 = async (fileDownloadLink: FileDownloadPayload) => {
    const { pageNumber = 1, mimeType = "pdf" } = this.config;
    if (mimeType.includes("pdf")) {
      const targetRasterWidth = this.computeInitialRasterTarget(this.config.width);
      const { image, pdf, injectedStyleEls, rasterWidth, unscaledPageWidth, unscaledPageHeight } =
        await pdfToImage(
          fileDownloadLink,
          pageNumber,
          { targetRasterWidth, priority: "background" },
          "background"
        );
      let pdfMaxPages: number | undefined;
      if (pdf) {
        pdfMaxPages = pdf.numPages;
        void releaseOwnedPdfDocument(pdf).then(() => {
          for (const el of injectedStyleEls) {
            el.remove();
          }
        });
      }
      return { image, pdf: null, pdfMaxPages, rasterWidth, unscaledPageWidth, unscaledPageHeight };
    }
    if (mimeType.includes("image")) {
      const base64 = await toDataUrl(fileDownloadLink, mimeType);
      return {
        base64,
        pdf: null,
        pdfMaxPages: undefined,
        rasterWidth: undefined,
      };
    }
    return { base64: null, pdf: null, pdfMaxPages: undefined };
  };

  loadFileIntoGroup = (group: Konva.Group) => {
    const parkKey = this.parkKey();
    const parked = parkKey ? takeParkedRaster(parkKey) : null;
    fileUrlLoadsInFlight.add(group);
    void (async () => {
      let followUp: AnnotationFollowUp | undefined;
      try {
        // A parked sheet needs no download or render, so it does not wait in the load queue.
        followUp = parked
          ? await this.restoreFromParked(group, parked)
          : await withFileUrlLoadSlot(() => this.runLoadFileIntoGroup(group));
      } finally {
        fileUrlLoadsInFlight.delete(group);
      }
      // Annotations load after the queue place is released; `cdf.ts` serializes their fetches.
      await followUp?.();
    })();
  };

  private reparkRaster = (entry: ParkedRasterEntry): void => {
    const key = this.parkKey();
    if (key) {
      parkRaster(key, entry);
    } else if (typeof ImageBitmap !== "undefined" && entry.image instanceof ImageBitmap) {
      entry.image.close();
    }
  };

  private restoreFromParked = async (
    group: Konva.Group,
    parked: ParkedRasterEntry
  ): Promise<AnnotationFollowUp | undefined> => {
    const endMountSpan = perfSpan("undo:sheet-mounted");
    const attached = await waitUntilAttached(group, this.isDestroyed);
    if (this.destroyed) {
      this.reparkRaster(parked);
      this.settleDetachedLoad();
      return undefined;
    }
    if (!attached) {
      log.warn("[FileURL] Restored sheet never attached; loading it normally", {
        shapeId: this.config.id,
      });
      this.reparkRaster(parked);
      return withFileUrlLoadSlot(() => this.runLoadFileIntoGroup(group));
    }

    const layout = this.resolveDisplayDimensions(group);
    const dims = getRasterImageDimensions(parked.image);
    const displayW = layout?.displayW ?? dims.width;
    const displayH = layout?.displayH ?? dims.height;
    this.pageUnscaledW = parked.pageUnscaledW;
    this.pageUnscaledH = parked.pageUnscaledH;

    const content = this.mountPdfContent(
      group,
      parked.image,
      parked.rasterWidth ?? dims.width,
      parked.rasterHeight ?? dims.height,
      parked.pdfMaxPages,
      displayW,
      displayH,
      layout?.usePersistedLayout ?? false
    );
    if (!content || this.destroyed) return undefined;
    endMountSpan();

    // In the background, fetch pdfSource so raster upgrade/detail zoom works
    void (async () => {
      try {
        const fileDownloadLink = await this.config.getURLFunc(this.config);
        if (this.destroyed) return;
        this.pdfSource = fileDownloadLink;
        this.shape.getStage()?.fire("fileUrlRasterReady");
      } catch (err) {
        log.warn("[FileURL] Background pdfSource fetch failed after parked hit", {
          shapeId: this.config.id,
          err,
        });
      }
    })();

    return this.annotationFollowUp(content, displayW, displayH, {
      acceptStaleAnnotations: true,
      preloaded: parked.annotations,
    });
  };

  private runLoadFileIntoGroup = async (
    group: Konva.Group
  ): Promise<AnnotationFollowUp | undefined> => {
    if (this.destroyed) {
      this.settleDetachedLoad();
      return undefined;
    }

    const shapeId = group.id();
    if (shapeId) {
      unregisterFileUrlRasterController(shapeId);
    }
    this.disposeCurrentImageSource();
    this.hideDetail();
    this.renderGeneration++;

    const {
      pageNumber = 1,
      getURLFunc,
      onLoadListeners,
      onErrorListeners,
      fileReference: _fileReference,
      mimeType: _mimeType,
    } = this.config;
    try {
      const mimeType = this.config.mimeType ?? "pdf";

      const fileDownloadLink = await getURLFunc(this.config);
      if (this.destroyed) {
        this.settleDetachedLoad();
        return undefined;
      }
      this.pdfSource = fileDownloadLink;

      // Handle blank/placeholder URL (file reference missing)
      if (fileDownloadLink === "about:blank") {
        log.warn("[FileURL] Skipping file load — unresolved fileReference", {
          shapeId: this.config.id,
          fileReference: this.config.fileReference,
        });
        const fileName = this.config.fileName || "Unknown";

        // Show toast notification
        if (globalShowToast) {
          globalShowToast({
            title: "File Reference Missing",
            message:
              "This file background was saved before file references were stored. Please re-save the blueprint to restore this link.",
            variant: "warning",
            fileName,
            duration: 15000,
          });
        }

        // Still call onLoadListeners so the component doesn't hang
        if (onLoadListeners && onLoadListeners.length > 0) {
          onLoadListeners.forEach((onLoad) => {
            if (onLoad && typeof onLoad === "function") {
              onLoad(this);
            }
          });
        }

        return;
      }

      if (mimeType.includes("pdf")) {
        const layout = this.resolveDisplayDimensions(group);
        const targetRasterWidth = this.computeInitialRasterTarget(layout?.displayW);
        const {
          image,
          pdf,
          injectedStyleEls,
          rasterWidth,
          rasterHeight,
          unscaledPageWidth,
          unscaledPageHeight,
        } = await pdfToImage(
          fileDownloadLink,
          pageNumber,
          {
            targetRasterWidth,
            priority: "mount",
          },
          "mount"
        );

        let pdfMaxPages: number | undefined;
        if (pdf) {
          pdfMaxPages = pdf.numPages;
          void releaseOwnedPdfDocument(pdf).then(() => {
            for (const el of injectedStyleEls) {
              el.remove();
            }
          });
        }

        const dims = getRasterImageDimensions(image);
        const usePersistedLayout = layout?.usePersistedLayout ?? false;
        const displayW = layout?.displayW ?? dims.width;
        const displayH = layout?.displayH ?? dims.height;
        this.pageUnscaledW = unscaledPageWidth;
        this.pageUnscaledH = unscaledPageHeight;

        const content = this.mountPdfContent(
          group,
          image,
          rasterWidth ?? dims.width,
          rasterHeight ?? dims.height,
          pdfMaxPages,
          displayW,
          displayH,
          usePersistedLayout
        );
        return this.annotationFollowUp(content, displayW, displayH);
      }

      if (mimeType.includes("image")) {
        const base64 = await toDataUrl(fileDownloadLink, mimeType);
        const image = new Image();
        let imageFollowUp: AnnotationFollowUp | undefined;
        await new Promise<void>((resolve, reject) => {
          image.onload = () => {
            void (async () => {
              try {
                const layer = group.getLayer();
                if (!layer) {
                  log.warn(
                    "[FileURL] Image decoded but group is detached — settling load without mounting pdf-content"
                  );
                  this.settleDetachedLoad();
                  resolve();
                  return;
                }

                const naturalW = image.naturalWidth || image.width;
                const naturalH = image.naturalHeight || image.height;
                const layout = this.resolveDisplayDimensions(group);
                const usePersistedLayout = layout?.usePersistedLayout ?? false;
                const displayW = layout?.displayW ?? naturalW;
                const displayH = layout?.displayH ?? naturalH;
                this.displayLayoutW = displayW;
                this.displayLayoutH = displayH;

                if (!usePersistedLayout) {
                  group.width(naturalW);
                  group.height(naturalH);
                }

                const pdfContentGroup = new Konva.Group({
                  x: 0,
                  y: 0,
                  width: displayW,
                  height: displayH,
                  name: "pdf-content",
                  groupId: group.id(),
                  forceSelectGroup: true,
                  preventSerialize: true,
                });

                const kBaseImage = new Konva.Image({
                  image,
                  width: displayW,
                  height: displayH,
                  stroke: "black",
                  strokeWidth: 1,
                  groupId: group.id(),
                  forceSelectGroup: true,
                  preventSerialize: true,
                });
                this.kBaseImage = kBaseImage;
                this.currentImageSource = image;
                this.currentRasterWidth = naturalW;

                pdfContentGroup.add(kBaseImage);
                setZIndexClamped(kBaseImage, 1);

                const baseRect = new Konva.Rect({
                  x: 0,
                  y: 0,
                  width: displayW,
                  height: displayH,
                  fill: "#E8E8E8",
                  groupId: group.id(),
                  forceSelectGroup: true,
                  preventSerialize: true,
                });
                pdfContentGroup.add(baseRect);
                setZIndexClamped(baseRect, 0);

                group.add(pdfContentGroup);
                setZIndexClamped(pdfContentGroup, 0);

                group.setAttr("PDFCurrentPage", pageNumber);

                const fileName =
                  this.config.fileName || this.config.fileReference?.externalId || "Unnamed File";
                const labelHeight = 40;
                const labelPadding = 4;
                const labelOffset = 20;

                const labelBg = new Konva.Rect({
                  x: 0,
                  y: -(labelHeight + labelOffset),
                  width: displayW,
                  height: labelHeight,
                  fill: "transparent",
                  stroke: "transparent",
                  strokeWidth: 0,
                  groupId: group.id(),
                  forceSelectGroup: true,
                  preventSerialize: true,
                });
                group.add(labelBg);
                setZIndexClamped(labelBg, 2);

                const labelText = new Konva.Text({
                  x: labelPadding,
                  y: -(labelHeight + labelOffset) + labelPadding,
                  text: fileName,
                  fontSize: 18,
                  fontFamily:
                    "'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif",
                  fontWeight: "bold",
                  fill: "#333333",
                  width: displayW - labelPadding * 2,
                  ellipsis: true,
                  groupId: group.id(),
                  forceSelectGroup: true,
                  preventSerialize: true,
                });
                group.add(labelText);
                setZIndexClamped(labelText, 3);

                layer.batchDraw();

                if (onLoadListeners && onLoadListeners.length > 0) {
                  onLoadListeners.forEach((onLoad) => {
                    if (onLoad && typeof onLoad === "function") {
                      onLoad(this);
                    }
                  });
                }

                imageFollowUp = this.annotationFollowUp(pdfContentGroup, displayW, displayH);
                resolve();
              } catch (loadErr) {
                reject(loadErr);
              }
            })();
          };
          image.onerror = (err) => {
            log.error("FileURL: Image load error", err);
            const fileName = this.config.fileName || "Unknown";
            const error = new Error(
              "The file format may be unsupported or corrupted. Please check the file and try again."
            );

            if (globalShowToast) {
              globalShowToast({
                title: "Failed to Load Image",
                message: error.message,
                variant: "error",
                fileName,
                duration: 20000,
              });
            }

            if (onErrorListeners && onErrorListeners.length > 0) {
              onErrorListeners.forEach((onError) => {
                if (onError && typeof onError === "function") {
                  onError(this, error);
                }
              });
            }
            reject(error);
          };
          image.src = base64;
        });
        return imageFollowUp;
      }

      throw new Error("File format not supported. Only PDF and image files are supported.");
    } catch (e: unknown) {
      log.error("FileURL: Load error", e);
      const rawMessage =
        typeof e === "object" && e !== null && "message" in e ? e.message : undefined;
      const errorMessage =
        typeof rawMessage === "string" && rawMessage ? rawMessage : "Failed to load file";
      const fileName = this.config.fileName || "Unknown";
      const error = e instanceof Error ? e : new Error(errorMessage);

      // Show toast notification
      if (globalShowToast) {
        globalShowToast({
          title: "File Load Error",
          message: errorMessage,
          variant: "error",
          fileName,
          duration: 20000,
        });
      }

      // Call error listeners
      if (onErrorListeners && onErrorListeners.length > 0) {
        onErrorListeners.forEach((onError) => {
          if (onError && typeof onError === "function") {
            onError(this, error);
          }
        });
      }
    }
  };

  loadAnnotationsIntoGroup = async (
    annotationContainer: Konva.Group,
    layoutW: number,
    layoutH: number,
    options?: AnnotationLoadOptions
  ) => {
    const { onAnnotationClick, getAnnotationsFunc, onAnnotationsLoad } = this.config;
    if (!getAnnotationsFunc) {
      log.debug("[FileURL] No getAnnotationsFunc provided, skipping annotation load");
      return;
    }
    if (this.destroyed) {
      onAnnotationsLoad?.([], [], this.config.id);
      return;
    }
    try {
      log.debug("[FileURL] Loading annotations for file", {
        fileId: this.config.id,
        fileName: this.config.fileName,
        fileReference: this.config.fileReference,
      });

      const configForAnnotations = options?.acceptStaleAnnotations
        ? { ...this.config, acceptStaleAnnotations: true }
        : this.config;
      const annotations = options?.preloaded ?? (await getAnnotationsFunc(configForAnnotations));
      this.lastLoadedAnnotations = annotations;

      // The document can be removed (undo, delete) while the annotation query is in flight.
      // Its rects would be orphans, so settle the load without handing them over.
      if (this.destroyed || !annotationContainer.getLayer() || !this.shape.getLayer()) {
        log.debug("[FileURL] Document removed while annotations loaded; dropping them", {
          fileId: this.config.id,
        });
        if (onAnnotationsLoad) {
          onAnnotationsLoad([], [], this.config.id);
        }
        return;
      }

      log.debug("[FileURL] Received annotations", {
        count: annotations.length,
        layoutWidth: layoutW,
        layoutHeight: layoutH,
      });

      if (annotations.length === 0) {
        log.debug("[FileURL] No annotations to display");
        if (onAnnotationsLoad) {
          onAnnotationsLoad([], [], this.config.id);
        }
        return;
      }

      // Filter to only the current page — cdf.ts returns all pages, but we render one at a time.
      // Using forEach instead of spread (group.add(...N)) avoids call-stack overflow for large annotation counts.
      const currentPage = this.config.pageNumber ?? 1;
      const currentPageAnnotations = annotations
        .filter((a) => ((a.metadata?.page as number) ?? 1) === currentPage)
        .filter(isDiagramDisplayAnnotation);

      log.debug("[FileURL] Rendering annotations for page", {
        currentPage,
        total: annotations.length,
        onPage: currentPageAnnotations.length,
      });

      const annotationShapes = currentPageAnnotations.map((a) => {
        const x = a.x * layoutW;
        const y = a.y * layoutH;
        const width = a.width * layoutW;
        const height = a.height * layoutH;

        const newShape = new Konva.Rect({
          x,
          y,
          width,
          height,
          stroke: "transparent",
          strokeWidth: 1,
          unselectable: true,
          preventSerialize: true,
          groupId: this.config.id,
          id: a.id,
          type: "FILE_ANNOTATION",
          name: "annotation",
        });
        if (onAnnotationClick) {
          newShape.on("click", () => {
            if (onAnnotationClick) onAnnotationClick(a, newShape);
          });
        }
        return newShape;
      });

      if (annotationShapes.length > 0) {
        // Use forEach to avoid call-stack overflow when spreading large arrays
        annotationShapes.forEach((shape) => annotationContainer.add(shape));
        log.debug("[FileURL] Added annotation shapes to group", {
          count: annotationShapes.length,
        });
        // Force redraw
        annotationContainer.getLayer()?.draw();
      }
      if (onAnnotationsLoad) {
        onAnnotationsLoad(currentPageAnnotations, annotationShapes, this.config.id);
      }
    } catch (e) {
      log.error("[FileURL] Error loading annotations", e);
      if (onAnnotationsLoad) {
        onAnnotationsLoad([], [], this.config.id);
      }
    }
  };
}
