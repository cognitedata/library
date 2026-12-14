/**
 * REGRESSION: isCanvasContentReady must not wedge on the sidebar add-file path.
 *
 * History:
 * - annotationLoadGeneration only bumps via blueprintOnAnnotationsLoad (server hydrate path).
 * - Sidebar addFile (useBlueprint.tsx) used a separate onAnnotationsLoad that never bumped it.
 * - isCanvasContentReady gated on annotationLoadGeneration > 0 → overlay stuck forever after
 *   sidebar add when the initial load had already completed (annotationLoadGeneration started at 0).
 * - Fix: introduce hasCompletedInitialLoad; once set, the annotationLoadGeneration gate is
 *   bypassed so sidebar-added FILE_URL shapes don't re-wedge the overlay.
 * - Fix: when PDF renders have settled (pdfRenderGeneration > 0 && !pdfRendersPending), the
 *   annotationLoadGeneration gate is also bypassed so 10+ background files don't wedge on
 *   annotation callbacks that never fire.
 * - Fix: after rename/save, post-save cache refresh can surface FILE_URL shapes while
 *   pdfRenderGeneration stays 0 (canvas skip path). pdfReady must bypass when
 *   hasCompletedInitialLoad && !pdfRendersPending — same pattern as annotationsReady.
 *
 * LOCK: do NOT remove hasCompletedInitialLoad or pdfsSettled from the annotationsReady formula
 *
 * Implementation: extract computeIsCanvasContentReady to
 * src/Blueprint/utils/canvas-overlay-gate.ts so it is testable in isolation.
 */

import { computeIsCanvasContentReady } from "@/Blueprint/utils/canvas-overlay-gate";
import { describe, expect, it } from "vitest";

const READY_BASE = {
  ornateReadyGeneration: 1,
  canvasHydrationComplete: true,
  hasFileUrlShapes: false,
  annotationsPending: false,
  annotationLoadGeneration: 0,
  hasCompletedInitialLoad: false,
  pdfRenderGeneration: 0,
  pdfRendersPending: false,
} as const;

describe("computeIsCanvasContentReady", () => {
  describe("no FILE_URL shapes — overlay gates are trivially satisfied", () => {
    it("returns true when ornate is ready and hydration complete", () => {
      expect(computeIsCanvasContentReady(READY_BASE)).toBe(true);
    });

    it("returns false when ornate has not emitted its first readyGeneration", () => {
      expect(computeIsCanvasContentReady({ ...READY_BASE, ornateReadyGeneration: 0 })).toBe(false);
    });

    it("returns false when canvas hydration is not yet complete", () => {
      expect(computeIsCanvasContentReady({ ...READY_BASE, canvasHydrationComplete: false })).toBe(
        false
      );
    });
  });

  describe("hasFileUrlShapes=true — annotationLoadGeneration gate (server hydrate path)", () => {
    it("returns false before first annotations load completes when PDFs are not settled", () => {
      expect(
        computeIsCanvasContentReady({
          ...READY_BASE,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 0,
          hasCompletedInitialLoad: false,
          pdfRenderGeneration: 0,
        })
      ).toBe(false);
    });

    it("returns true when PDFs settled even if annotationLoadGeneration is still 0", () => {
      expect(
        computeIsCanvasContentReady({
          ...READY_BASE,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 0,
          hasCompletedInitialLoad: false,
          pdfRenderGeneration: 1,
        })
      ).toBe(true);
    });

    it("returns true after first annotations load completes (generation > 0)", () => {
      expect(
        computeIsCanvasContentReady({
          ...READY_BASE,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 1,
          pdfRenderGeneration: 1,
        })
      ).toBe(true);
    });

    it("returns false while annotations are still pending even when generation > 0", () => {
      expect(
        computeIsCanvasContentReady({
          ...READY_BASE,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 1,
          annotationsPending: true,
          pdfRenderGeneration: 1,
        })
      ).toBe(false);
    });
  });

  describe("hasCompletedInitialLoad bypass — sidebar add-file path", () => {
    it("returns false when sidebar adds FILE_URL shapes post-initial-load while PDF renders are still pending", () => {
      expect(
        computeIsCanvasContentReady({
          ...READY_BASE,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 0,
          hasCompletedInitialLoad: false,
          pdfRenderGeneration: 1,
          pdfRendersPending: true,
        })
      ).toBe(false);
    });

    it("returns true after sidebar add when hasCompletedInitialLoad=true (fix)", () => {
      // Same state as above but hasCompletedInitialLoad is true.
      // The overlay must not re-wedge just because annotationLoadGeneration stayed at 0.
      expect(
        computeIsCanvasContentReady({
          ...READY_BASE,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 0,
          hasCompletedInitialLoad: true,
          pdfRenderGeneration: 1,
        })
      ).toBe(true);
    });

    it("stays ready while a restored sheet's annotations load after hasCompletedInitialLoad=true", () => {
      // Undo restores sheets whose boxes arrive later; that must not pause rule evaluation.
      expect(
        computeIsCanvasContentReady({
          ...READY_BASE,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 0,
          hasCompletedInitialLoad: true,
          annotationsPending: true,
          pdfRenderGeneration: 1,
        })
      ).toBe(true);
    });
  });

  describe("hasFileUrlShapes=true — pdfRenderGeneration gate", () => {
    it("returns false when pdfRenderGeneration=0 (PDF not yet settled)", () => {
      expect(
        computeIsCanvasContentReady({
          ...READY_BASE,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 1,
          pdfRenderGeneration: 0,
        })
      ).toBe(false);
    });

    it("returns false while pdfRendersPending even with generation > 0", () => {
      expect(
        computeIsCanvasContentReady({
          ...READY_BASE,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 1,
          pdfRenderGeneration: 1,
          pdfRendersPending: true,
        })
      ).toBe(false);
    });

    it("returns true after rename/save when hasCompletedInitialLoad bypasses pdfRenderGeneration=0", () => {
      expect(
        computeIsCanvasContentReady({
          ...READY_BASE,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 0,
          hasCompletedInitialLoad: true,
          pdfRenderGeneration: 0,
          pdfRendersPending: false,
        })
      ).toBe(true);
    });

    it("returns false while pdfRendersPending even with hasCompletedInitialLoad=true", () => {
      expect(
        computeIsCanvasContentReady({
          ...READY_BASE,
          hasFileUrlShapes: true,
          hasCompletedInitialLoad: true,
          pdfRenderGeneration: 0,
          pdfRendersPending: true,
        })
      ).toBe(false);
    });
  });
});
