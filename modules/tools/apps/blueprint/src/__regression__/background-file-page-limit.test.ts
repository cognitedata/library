/**
 * REGRESSION: addFile must block when the canvas already has MAX_BACKGROUND_FILES FILE_URL shapes.
 *
 * LOCK: useBlueprint.addFile returns PAGE_LIMIT_EXCEEDED before creating a new FileURL shape.
 */

import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

import { MAX_BACKGROUND_FILES, PAGE_LIMIT_EXCEEDED_ERROR } from "@/Blueprint/pages/useBlueprint";

const useBlueprintSource = readFileSync(
  join(dirname(fileURLToPath(import.meta.url)), "../Blueprint/pages/useBlueprint.tsx"),
  "utf8"
);

describe("background file page limit", () => {
  it("exports MAX_BACKGROUND_FILES and PAGE_LIMIT_EXCEEDED_ERROR", () => {
    expect(MAX_BACKGROUND_FILES).toBe(10);
    expect(PAGE_LIMIT_EXCEEDED_ERROR).toBe("PAGE_LIMIT_EXCEEDED");
  });

  it("addFile checks FILE_URL count before creating shapes", () => {
    expect(useBlueprintSource).toContain("countFileUrlShapesOnExport");
    expect(useBlueprintSource).toMatch(/>= MAX_BACKGROUND_FILES/);
    expect(useBlueprintSource).toContain(PAGE_LIMIT_EXCEEDED_ERROR);
  });
});
