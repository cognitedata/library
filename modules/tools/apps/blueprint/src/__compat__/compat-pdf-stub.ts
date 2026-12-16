import { vi } from "vitest";

type PdfToImageModule = typeof import("@/ornate/shapes/file-url/pdf-to-image");

/**
 * The PDF rasterizer needs a canvas and a worker, which the headless run has not: it answers with
 * a blank square at the requested width and the page count the sheet has stored. Sheets keep their stored size (persisted layout), so
 * nothing the compatibility run compares depends on the raster.
 */
export function withStubbedPdf(actual: PdfToImageModule): PdfToImageModule {
  return {
    ...actual,
    pdfToImage: vi.fn(
      async (file: unknown, _page: unknown, params: { targetRasterWidth: number }) => {
        const size = Math.max(10, Math.round(params.targetRasterWidth));
        return {
          image: Object.assign(new Image(), { width: size, height: size }),
          // `getURLFunc` hands out a buffer as long as the sheet's stored page count.
          pdf: { numPages: file instanceof ArrayBuffer ? file.byteLength : 1 } as never,
          injectedStyleEls: [],
          rasterWidth: size,
          rasterHeight: size,
          unscaledPageWidth: size,
          unscaledPageHeight: size,
        };
      }
    ) as unknown as PdfToImageModule["pdfToImage"],
    pdfRegionToImage: vi.fn() as unknown as PdfToImageModule["pdfRegionToImage"],
    releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined),
  };
}
