export type CanvasContentReadyInput = {
  ornateReadyGeneration: number;
  canvasHydrationComplete: boolean;
  hasFileUrlShapes: boolean;
  annotationsPending: boolean;
  annotationLoadGeneration: number;
  hasCompletedInitialLoad: boolean;
  pdfRenderGeneration: number;
  pdfRendersPending: boolean;
};

export function computeIsCanvasContentReady(input: CanvasContentReadyInput): boolean {
  const pdfsSettled = input.pdfRenderGeneration > 0 && !input.pdfRendersPending;
  // After the first load, boxes still arriving for a restored or added sheet never block the canvas.
  const annotationsReady =
    !input.hasFileUrlShapes ||
    input.hasCompletedInitialLoad ||
    (!input.annotationsPending && (input.annotationLoadGeneration > 0 || pdfsSettled));
  const pdfReady =
    !input.hasFileUrlShapes ||
    pdfsSettled ||
    (input.hasCompletedInitialLoad && !input.pdfRendersPending);
  return (
    input.ornateReadyGeneration > 0 && input.canvasHydrationComplete && annotationsReady && pdfReady
  );
}

export type WaitForInFlightPdfLoadsInput = {
  isDirty: boolean;
  allFileUrlNodesOnCanvas: boolean;
  pdfLoadInFlight: boolean;
};

export function shouldWaitForInFlightPdfLoads(input: WaitForInFlightPdfLoadsInput): boolean {
  return input.allFileUrlNodesOnCanvas && (input.isDirty || input.pdfLoadInFlight);
}
