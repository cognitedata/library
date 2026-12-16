import { computeIsCanvasContentReady, shouldWaitForInFlightPdfLoads } from "./canvas-overlay-gate";

describe("canvas-overlay-gate", () => {
  const baseReady = {
    ornateReadyGeneration: 1,
    canvasHydrationComplete: true,
    hasFileUrlShapes: false,
    annotationsPending: false,
    annotationLoadGeneration: 0,
    hasCompletedInitialLoad: false,
    pdfRenderGeneration: 0,
    pdfRendersPending: false,
  };

  describe("computeIsCanvasContentReady", () => {
    it("is true when ornate and hydration are ready without file-url shapes", () => {
      expect(computeIsCanvasContentReady(baseReady)).toBe(true);
    });

    it("waits for annotations when file-url shapes exist", () => {
      expect(
        computeIsCanvasContentReady({
          ...baseReady,
          hasFileUrlShapes: true,
          annotationsPending: true,
        })
      ).toBe(false);

      expect(
        computeIsCanvasContentReady({
          ...baseReady,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 1,
        })
      ).toBe(false);
    });

    it("stays ready after initial load when FILE_URL shapes appear without pdfRenderGeneration bump", () => {
      expect(
        computeIsCanvasContentReady({
          ...baseReady,
          hasFileUrlShapes: true,
          hasCompletedInitialLoad: true,
        })
      ).toBe(true);
    });

    it("ignores pending annotations after the initial load but still waits for them before it", () => {
      const pending = { ...baseReady, hasFileUrlShapes: true, annotationsPending: true };
      expect(
        computeIsCanvasContentReady({
          ...pending,
          pdfRenderGeneration: 1,
          annotationLoadGeneration: 1,
        })
      ).toBe(false);
      expect(computeIsCanvasContentReady({ ...pending, hasCompletedInitialLoad: true })).toBe(true);
      expect(
        computeIsCanvasContentReady({
          ...pending,
          hasCompletedInitialLoad: true,
          pdfRendersPending: true,
        })
      ).toBe(false);
    });

    it("allows annotations when PDFs settled even without annotationLoadGeneration bump", () => {
      expect(
        computeIsCanvasContentReady({
          ...baseReady,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 0,
          pdfRenderGeneration: 1,
        })
      ).toBe(true);
    });

    it("waits for pdf render generation when file-url shapes exist", () => {
      expect(
        computeIsCanvasContentReady({
          ...baseReady,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 1,
          pdfRenderGeneration: 0,
        })
      ).toBe(false);

      expect(
        computeIsCanvasContentReady({
          ...baseReady,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 1,
          pdfRenderGeneration: 1,
          pdfRendersPending: true,
        })
      ).toBe(false);

      expect(
        computeIsCanvasContentReady({
          ...baseReady,
          hasFileUrlShapes: true,
          annotationLoadGeneration: 1,
          pdfRenderGeneration: 1,
        })
      ).toBe(true);
    });
  });

  describe("shouldWaitForInFlightPdfLoads", () => {
    it("waits when all file nodes on canvas and dirty or in flight", () => {
      expect(
        shouldWaitForInFlightPdfLoads({
          allFileUrlNodesOnCanvas: true,
          isDirty: true,
          pdfLoadInFlight: false,
        })
      ).toBe(true);

      expect(
        shouldWaitForInFlightPdfLoads({
          allFileUrlNodesOnCanvas: true,
          isDirty: false,
          pdfLoadInFlight: true,
        })
      ).toBe(true);
    });

    it("does not wait when file nodes are not all on canvas", () => {
      expect(
        shouldWaitForInFlightPdfLoads({
          allFileUrlNodesOnCanvas: false,
          isDirty: true,
          pdfLoadInFlight: true,
        })
      ).toBe(false);
    });
  });
});
