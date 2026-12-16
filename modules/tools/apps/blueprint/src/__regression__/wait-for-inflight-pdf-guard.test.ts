/**
 * REGRESSION: importFileUrlShapesNeedingHydration skip guard must account for in-flight PDFs
 * even after isDirty clears (e.g. immediately after a save).
 *
 * History:
 * - waitForInFlightPdfLoads = isDirtyRef.current && allFileUrlNodesOnCanvas
 * - After save, isDirty clears. If the post-save React Query cache refresh runs its
 *   annotation-load effect while a sidebar-added PDF is still rendering, the skip-guard
 *   falls through and importFileUrlShapesNeedingHydration destroys the in-flight FILE_URL
 *   node — flashing the full-screen overlay or restarting the PDF load from scratch.
 *   (Same failure class as the multi-page explode bug in project-customization.md.)
 * - Fix: extend the guard to also skip when allFileUrlNodesOnCanvas && pdfLoadInFlight,
 *   not only when isDirty.
 *
 * LOCK: shouldWaitForInFlightPdfLoads must satisfy all cases in the table below.
 * Do NOT collapse the pdfLoadInFlight branch back into an isDirty-only check.
 *
 * Implementation: extract shouldWaitForInFlightPdfLoads to
 * src/Blueprint/utils/canvas-overlay-gate.ts so it is testable in isolation.
 */

import { shouldWaitForInFlightPdfLoads } from "@/Blueprint/utils/canvas-overlay-gate";
import { describe, expect, it } from "vitest";

describe("shouldWaitForInFlightPdfLoads", () => {
  //
  // Cases where we MUST wait (do not call importFileUrlShapesNeedingHydration)
  //

  it("waits when isDirty and FILE_URL nodes are on canvas — classic explode/save in progress", () => {
    expect(
      shouldWaitForInFlightPdfLoads({
        isDirty: true,
        allFileUrlNodesOnCanvas: true,
        pdfLoadInFlight: false,
      })
    ).toBe(true);
  });

  it("waits when PDF is still loading after save cleared isDirty — post-save race", () => {
    // This is the new case: save completes → isDirty = false, but PDF render is still pending.
    expect(
      shouldWaitForInFlightPdfLoads({
        isDirty: false,
        allFileUrlNodesOnCanvas: true,
        pdfLoadInFlight: true,
      })
    ).toBe(true);
  });

  it("waits when both isDirty and pdfLoadInFlight are true", () => {
    expect(
      shouldWaitForInFlightPdfLoads({
        isDirty: true,
        allFileUrlNodesOnCanvas: true,
        pdfLoadInFlight: true,
      })
    ).toBe(true);
  });

  //
  // Cases where we must NOT wait (importFileUrlShapesNeedingHydration should run)
  //

  it("does NOT wait when allFileUrlNodesOnCanvas is false — nodes need hydration", () => {
    // No canvas nodes → the skip guard doesn't apply; hydration must run.
    expect(
      shouldWaitForInFlightPdfLoads({
        isDirty: true,
        allFileUrlNodesOnCanvas: false,
        pdfLoadInFlight: false,
      })
    ).toBe(false);
  });

  it("does NOT wait when isDirty=false and no PDF load in flight — normal refresh path", () => {
    // Post-save, no PDF is loading. Hydration should proceed.
    expect(
      shouldWaitForInFlightPdfLoads({
        isDirty: false,
        allFileUrlNodesOnCanvas: true,
        pdfLoadInFlight: false,
      })
    ).toBe(false);
  });

  it("does NOT wait when all three inputs are false", () => {
    expect(
      shouldWaitForInFlightPdfLoads({
        isDirty: false,
        allFileUrlNodesOnCanvas: false,
        pdfLoadInFlight: false,
      })
    ).toBe(false);
  });

  it("does NOT wait when pdfLoadInFlight but no FILE_URL nodes are on canvas", () => {
    // pdfLoadInFlight with no nodes present means we're not in the guarded branch.
    expect(
      shouldWaitForInFlightPdfLoads({
        isDirty: false,
        allFileUrlNodesOnCanvas: false,
        pdfLoadInFlight: true,
      })
    ).toBe(false);
  });
});
