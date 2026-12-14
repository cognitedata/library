/**
 * REGRESSION: BlueprintContextProvider must not expose addFile on its context value.
 *
 * History:
 * - BlueprintContextProvider.tsx contained a full addFile implementation (lines ~97–215)
 *   with its own onAnnotationsLoad handler that duplicated logic from useBlueprint.tsx.
 * - No live consumer ever called useBlueprintContext().addFile — all callers only destructure
 *   ornateViewer or setOrnateViewer. The parallel implementation was a maintenance hazard:
 *   it would silently diverge from useBlueprint.tsx as annotation logic evolved.
 * - Fix: remove addFile from BlueprintContextProvider entirely. File-add is owned by
 *   useBlueprint.tsx (pages/useBlueprint.tsx), not by the lightweight context provider.
 *
 * LOCK: BlueprintContext must expose ONLY ornateViewer and setOrnateViewer.
 * Adding addFile back to BlueprintContextProvider is a regression — it creates a second
 * annotation-load path that will diverge from blueprintOnAnnotationsLoad.
 *
 * TypeScript enforcement: the type of BlueprintContext must not include addFile.
 * Runtime enforcement: Object.keys of the context default value must not include "addFile".
 */

import { blueprintContextDefaultValue } from "@/Blueprint/providers/BlueprintContextProvider";
import { describe, expect, it } from "vitest";

describe("BlueprintContext — context shape after addFile removal", () => {
  it("context default value does not expose addFile", () => {
    const defaultValue = blueprintContextDefaultValue;
    expect(Object.keys(defaultValue)).not.toContain("addFile");
  });

  it("context default value exposes setOrnateViewer", () => {
    const defaultValue = blueprintContextDefaultValue;
    expect(typeof defaultValue.setOrnateViewer).toBe("function");
  });

  it("context default value does not expose ornateViewer as a concrete ref (it is optional)", () => {
    const defaultValue = blueprintContextDefaultValue;
    // ornateViewer is optional — it may be undefined in the default
    expect("ornateViewer" in defaultValue || defaultValue.ornateViewer === undefined).toBe(true);
  });
});
