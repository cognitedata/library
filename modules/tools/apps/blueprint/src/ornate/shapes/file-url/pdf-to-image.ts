import { configurePdfWorker } from "@/utils/configurePdfWorker";
import * as PDFJS from "pdfjs-dist";
import type { PDFDocumentProxy } from "pdfjs-dist";

import { type PdfRenderPriority, withPdfRenderSlot } from "./pdf-render-slot";
import {
  RASTER_CONFIG,
  clampRasterWidth,
  getDetailMaxPixels,
  getMaxRasterPixels,
} from "./raster-config";

configurePdfWorker();

export type PdfDocumentSource = string | ArrayBuffer | PDFDocumentProxy;

const PDF_GET_DOCUMENT_OPTS = {
  disableStream: true,
  disableAutoFetch: true,
  /** Prevents pdf.js from injecting @font-face rules into document.head (blink FontResource leak). */
  disableFontFace: true,
} as const;

function isPdfDocumentProxy(file: PdfDocumentSource): file is PDFDocumentProxy {
  return typeof file !== "string" && !(file instanceof ArrayBuffer);
}

/** pdf.js transfers the buffer to its worker, detaching it on the main thread — copy first. */
function toPdfDocumentData(buffer: ArrayBuffer): Uint8Array {
  return new Uint8Array(buffer.slice(0));
}

function snapshotHeadStyles(): Set<Element> {
  return new Set(document.head.querySelectorAll("style"));
}

function collectInjectedStyles(before: Set<Element>): Element[] {
  const injected: Element[] = [];
  for (const el of document.head.querySelectorAll("style")) {
    if (!before.has(el)) {
      injected.push(el);
    }
  }
  return injected;
}

export function computeRenderScale(
  unscaledWidth: number,
  unscaledHeight: number,
  targetRasterWidth: number,
  maxWidth: number,
  maxPixels: number = getMaxRasterPixels()
): number {
  const targetWidth = clampRasterWidth(targetRasterWidth, maxWidth);
  let scale = unscaledWidth < targetWidth ? targetWidth / unscaledWidth : 1;

  const projectedWidth = unscaledWidth * scale;
  const projectedHeight = unscaledHeight * scale;
  const pixels = projectedWidth * projectedHeight;
  if (pixels > maxPixels) {
    scale *= Math.sqrt(maxPixels / pixels);
  }

  return scale;
}

async function canvasToImageSource(canvas: HTMLCanvasElement): Promise<CanvasImageSource> {
  if (typeof createImageBitmap === "function") {
    return createImageBitmap(canvas);
  }

  const dataUrl = canvas.toDataURL();
  return new Promise<HTMLImageElement>((resolve, reject) => {
    const image = new Image();
    image.onload = () => resolve(image);
    image.onerror = (err) => reject(err);
    image.src = dataUrl;
  });
}

export function getRasterImageDimensions(image: CanvasImageSource): {
  width: number;
  height: number;
} {
  if (image instanceof HTMLImageElement) {
    return {
      width: image.naturalWidth || image.width,
      height: image.naturalHeight || image.height,
    };
  }
  if (typeof ImageBitmap !== "undefined" && image instanceof ImageBitmap) {
    return { width: image.width, height: image.height };
  }
  const sized = image as { width?: number; height?: number };
  return { width: sized.width ?? 0, height: sized.height ?? 0 };
}

export type PdfToImageParams = {
  /** Target raster width in pixels (caller computes from display size × scale × quality). */
  targetRasterWidth: number;
  /** Max width cap for this render (defaults to MAX_RASTER_WIDTH). */
  maxRasterWidth?: number;
  /** Pixel budget for this render (defaults to MAX_RASTER_PIXELS). */
  maxPixels?: number;
  /** Priority for the PDF render slot (defaults to 'background'). */
  priority?: PdfRenderPriority;
};

export type PdfToImageResult = {
  image: CanvasImageSource;
  pdf: PDFDocumentProxy;
  injectedStyleEls: Element[];
  rasterWidth: number;
  rasterHeight: number;
  unscaledPageWidth: number;
  unscaledPageHeight: number;
};

export type PdfRegionUnscaled = {
  x: number;
  y: number;
  w: number;
  h: number;
};

export type PdfRegionToImageParams = {
  regionUnscaled: PdfRegionUnscaled;
  targetRasterWidth: number;
  maxRasterWidth?: number;
  maxPixels?: number;
  /** Priority for the PDF render slot (defaults to 'background'). */
  priority?: PdfRenderPriority;
};

export type PdfRegionToImageResult = {
  image: CanvasImageSource;
  pdf: PDFDocumentProxy;
  injectedStyleEls: Element[];
  rasterWidth: number;
  rasterHeight: number;
  scale: number;
};

async function loadPdfPage(
  file: PdfDocumentSource
): Promise<{ pdf: PDFDocumentProxy; ownedDocument: boolean; styleSnapshot: Set<Element> | null }> {
  const ownedDocument = !isPdfDocumentProxy(file);
  const styleSnapshot = ownedDocument ? snapshotHeadStyles() : null;

  const pdf = isPdfDocumentProxy(file)
    ? file
    : await PDFJS.getDocument({
        ...(typeof file === "string" ? { url: file } : { data: toPdfDocumentData(file) }),
        ...PDF_GET_DOCUMENT_OPTS,
      } as Parameters<typeof PDFJS.getDocument>[0]).promise;

  return { pdf, ownedDocument, styleSnapshot };
}

/**
 * Rasterize a PDF page to a decoded image at the requested pixel width.
 */
export const pdfToImage = async (
  file: PdfDocumentSource,
  pageNumber: number,
  params: PdfToImageParams,
  priorityArg?: PdfRenderPriority
): Promise<PdfToImageResult> => {
  const maxWidth = params.maxRasterWidth ?? RASTER_CONFIG.MAX_RASTER_WIDTH;
  const maxPixels = params.maxPixels ?? getMaxRasterPixels();
  const priority = priorityArg ?? params.priority ?? "background";

  return withPdfRenderSlot(async () => {
    const { pdf, ownedDocument, styleSnapshot } = await loadPdfPage(file);

    const page = await pdf.getPage(pageNumber);
    const container = document.createElement("div");
    const canvas = document.createElement("canvas");
    const canvasContainer = document.body.appendChild(container);
    const context = canvas.getContext("2d");
    const unscaledViewport = page.getViewport({ scale: 1 });
    const scale = computeRenderScale(
      unscaledViewport.width,
      unscaledViewport.height,
      params.targetRasterWidth,
      maxWidth,
      maxPixels
    );
    const viewport = page.getViewport({ scale });
    canvas.width = viewport.width;
    canvas.height = viewport.height;

    const renderContext = {
      canvasContext: context!,
      canvas,
      viewport,
    };
    await page.render(renderContext).promise;
    canvasContainer.appendChild(canvas);
    const image = await canvasToImageSource(canvas);
    const rasterWidth = viewport.width;
    const rasterHeight = viewport.height;
    canvas.remove();
    container.remove();

    try {
      page.cleanup();
    } catch {
      // Best-effort — we only needed the rasterized page image.
    }

    const injectedStyleEls =
      ownedDocument && styleSnapshot ? collectInjectedStyles(styleSnapshot) : [];

    return {
      image,
      pdf,
      injectedStyleEls,
      rasterWidth,
      rasterHeight,
      unscaledPageWidth: unscaledViewport.width,
      unscaledPageHeight: unscaledViewport.height,
    };
  }, priority);
};

/**
 * Rasterize a sub-region of a PDF page at high resolution for viewport detail overlays.
 */
export const pdfRegionToImage = async (
  file: PdfDocumentSource,
  pageNumber: number,
  params: PdfRegionToImageParams,
  priorityArg?: PdfRenderPriority
): Promise<PdfRegionToImageResult> => {
  const maxWidth = params.maxRasterWidth ?? RASTER_CONFIG.DETAIL_MAX_RASTER_WIDTH;
  const maxPixels = params.maxPixels ?? getDetailMaxPixels();
  const priority = priorityArg ?? params.priority ?? "background";
  const { regionUnscaled } = params;

  return withPdfRenderSlot(async () => {
    const { pdf, ownedDocument, styleSnapshot } = await loadPdfPage(file);

    const page = await pdf.getPage(pageNumber);
    const container = document.createElement("div");
    const canvas = document.createElement("canvas");
    const canvasContainer = document.body.appendChild(container);
    const context = canvas.getContext("2d");

    const scale = computeRenderScale(
      regionUnscaled.w,
      regionUnscaled.h,
      params.targetRasterWidth,
      maxWidth,
      maxPixels
    );
    const viewport = page.getViewport({ scale });
    const rasterWidth = Math.ceil(regionUnscaled.w * scale);
    const rasterHeight = Math.ceil(regionUnscaled.h * scale);
    canvas.width = rasterWidth;
    canvas.height = rasterHeight;

    await page.render({
      canvasContext: context!,
      canvas,
      viewport,
      transform: [1, 0, 0, 1, -regionUnscaled.x * scale, -regionUnscaled.y * scale],
    }).promise;

    canvasContainer.appendChild(canvas);
    const image = await canvasToImageSource(canvas);
    canvas.remove();
    container.remove();

    try {
      page.cleanup();
    } catch {
      // Best-effort
    }

    const injectedStyleEls =
      ownedDocument && styleSnapshot ? collectInjectedStyles(styleSnapshot) : [];

    return { image, pdf, injectedStyleEls, rasterWidth, rasterHeight, scale };
  }, priority);
};

/**
 * pdfjs 6.x: release page/document resources after rasterizing. Do NOT call
 * `loadingTask` destroy — it terminates the shared PDF worker and breaks subsequent
 * getDocument calls (e.g. rule-toggle FILE_URL re-hydration).
 */
export async function releaseOwnedPdfDocument(pdf: PDFDocumentProxy): Promise<void> {
  try {
    await pdf.cleanup();
  } catch {
    // Best-effort — injected <style> removal is the critical DOM leak fix.
  }
}

/** @deprecated Use initialCapForBackgroundFileCount from raster-config. */
export { initialCapForBackgroundFileCount as minDocSizeForBackgroundFileCount } from "./raster-config";
