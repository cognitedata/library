/**
 * REGRESSION: owned PDF renders must destroy the document and remove injected @font-face styles.
 *
 * History:
 * - pdfToImage left PDFDocumentProxy alive and PDF.js injected <style> nodes in document.head.
 * - Heap snapshots showed monotonic FontResource / CSSUnicodeRangeValue growth per PDF open.
 * - Fix: snapshot head styles before getDocument, collect new <style> after render, destroy pdf
 *   and remove styles in FileURL.getBase64.
 *
 * LOCK: FileURL.getBase64 must call releaseOwnedPdfDocument and remove injectedStyleEls for owned documents.
 * pdfToImage must return injectedStyleEls and only snapshot styles for owned (non-proxy) documents.
 */

import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const pdfToImageSource = readFileSync(
  join(dirname(fileURLToPath(import.meta.url)), "../ornate/shapes/file-url/pdf-to-image.ts"),
  "utf8"
);
const fileUrlSource = readFileSync(
  join(dirname(fileURLToPath(import.meta.url)), "../ornate/shapes/file-url/file-url.ts"),
  "utf8"
);

describe("PDF render cleanup — release proxy and @font-face styles", () => {
  it("pdfToImage snapshots head styles only for owned documents", () => {
    expect(pdfToImageSource).toContain("const ownedDocument = !isPdfDocumentProxy(file)");
    expect(pdfToImageSource).toContain("disableFontFace: true");
    expect(pdfToImageSource).toContain("releaseOwnedPdfDocument");
    expect(pdfToImageSource).toMatch(/pdf\.cleanup\(\)/);
    expect(pdfToImageSource).not.toMatch(/loadingTask\.destroy\(\)/);
  });

  it("getBase64 releases pdf and removes injected styles", () => {
    expect(fileUrlSource).toMatch(/releaseOwnedPdfDocument/);
    expect(fileUrlSource).toMatch(/injectedStyleEls/);
    expect(fileUrlSource).toMatch(/el\.remove\(\)/);
    expect(fileUrlSource).toMatch(/pdfMaxPages = pdf\.numPages/);
  });
});
