/**
 * REGRESSION: sidebar addFile must filter suppressed (user-deleted) diagram annotation rects.
 *
 * History:
 * - blueprintOnAnnotationsLoad (canonical handler in BlueprintPage.tsx) calls
 *   getSuppressedDiagramAnnotationIdsForFile + isDiagramAnnotationSuppressed to skip rects
 *   whose CDF annotation IDs were previously deleted by the user.
 * - useBlueprint.tsx addFile used its own inline onAnnotationsLoad handler that did NOT call
 *   these functions — deleted annotation rects reappeared whenever a file was added via the
 *   sidebar after the initial load.
 *
 * LOCK: after routing useBlueprint.addFile through blueprintOnAnnotationsLoad, these invariants
 * must hold for both the server-hydrate path AND the sidebar-add path:
 *   1. getSuppressedDiagramAnnotationIdsForFile returns all suppressed IDs from blueprint ornateShapes.
 *   2. isDiagramAnnotationSuppressed correctly identifies a suppressed annotation by its ID.
 *   3. An annotation whose ID is in the suppressed set must never produce a canvas rect.
 *
 * Do NOT change getSuppressedDiagramAnnotationIdsForFile or isDiagramAnnotationSuppressed
 * without updating these tests.
 */

import type { BlueprintDefinition } from "@/Blueprint/typings";
import {
  getSuppressedDiagramAnnotationIdsForFile,
  isDiagramAnnotationSuppressed,
} from "@/Blueprint/utils/annotation-canvas";
import { describe, expect, it } from "vitest";

const FILE_ID = "file-abc-123";
const OTHER_FILE_ID = "file-xyz-999";

function makeBlueprint(fileId: string, suppressedAnnotationIds: string[]): BlueprintDefinition {
  return {
    externalId: "bp-test",
    name: "test",
    ornateShapes: [
      {
        className: "Group",
        attrs: {
          id: fileId,
          type: "FILE_URL",
          suppressedDiagramAnnotationIds: suppressedAnnotationIds,
        },
        children: [],
      },
    ],
    shapeRuleGroups: {},
    ruleGroups: [],
    ruleBundles: [],
    nonPDFFiles: [],
    timeSeriesTags: [],
    createdBy: { email: "u@test.com", role: "viewer" as const },
    lastOpened: 1,
  };
}

describe("getSuppressedDiagramAnnotationIdsForFile", () => {
  it("returns suppressed ids from blueprint ornateShapes for the correct file", () => {
    const blueprint = makeBlueprint(FILE_ID, ["ann-1", "ann-2"]);
    const result = getSuppressedDiagramAnnotationIdsForFile(blueprint, FILE_ID);
    expect(result.has("ann-1")).toBe(true);
    expect(result.has("ann-2")).toBe(true);
  });

  it("returns empty set when the fileId does not match any FILE_URL shape", () => {
    const blueprint = makeBlueprint(FILE_ID, ["ann-1"]);
    const result = getSuppressedDiagramAnnotationIdsForFile(blueprint, OTHER_FILE_ID);
    expect(result.size).toBe(0);
  });

  it("returns empty set when blueprint has no suppressed ids for the file", () => {
    const blueprint = makeBlueprint(FILE_ID, []);
    const result = getSuppressedDiagramAnnotationIdsForFile(blueprint, FILE_ID);
    expect(result.size).toBe(0);
  });

  it("returns empty set when blueprint is undefined", () => {
    const result = getSuppressedDiagramAnnotationIdsForFile(undefined, FILE_ID);
    expect(result.size).toBe(0);
  });

  it("does not cross-contaminate ids from a different FILE_URL shape", () => {
    const blueprint: BlueprintDefinition = {
      ...makeBlueprint(FILE_ID, ["ann-1"]),
      ornateShapes: [
        {
          className: "Group",
          attrs: { id: FILE_ID, type: "FILE_URL", suppressedDiagramAnnotationIds: ["ann-1"] },
          children: [],
        },
        {
          className: "Group",
          attrs: {
            id: OTHER_FILE_ID,
            type: "FILE_URL",
            suppressedDiagramAnnotationIds: ["ann-other"],
          },
          children: [],
        },
      ],
    };
    const resultA = getSuppressedDiagramAnnotationIdsForFile(blueprint, FILE_ID);
    expect(resultA.has("ann-1")).toBe(true);
    expect(resultA.has("ann-other")).toBe(false);

    const resultB = getSuppressedDiagramAnnotationIdsForFile(blueprint, OTHER_FILE_ID);
    expect(resultB.has("ann-other")).toBe(true);
    expect(resultB.has("ann-1")).toBe(false);
  });
});

describe("isDiagramAnnotationSuppressed", () => {
  it("returns true for an annotation id present in the suppressed set", () => {
    const suppressed = new Set(["ann-1", "ann-2"]);
    expect(isDiagramAnnotationSuppressed(suppressed, "ann-1", FILE_ID)).toBe(true);
  });

  it("returns false for an annotation id not in the suppressed set", () => {
    const suppressed = new Set(["ann-1"]);
    expect(isDiagramAnnotationSuppressed(suppressed, "ann-safe", FILE_ID)).toBe(false);
  });

  it("returns false for an empty suppressed set (no annotations were deleted)", () => {
    const suppressed = new Set<string>();
    expect(isDiagramAnnotationSuppressed(suppressed, "ann-1", FILE_ID)).toBe(false);
  });
});

describe("suppression end-to-end: sidebar add path must not render deleted annotation rects", () => {
  it("simulates canonical onAnnotationsLoad suppression check for sidebar-added file", () => {
    // Blueprint has one deleted annotation on FILE_ID
    const blueprint = makeBlueprint(FILE_ID, ["deleted-ann-id"]);

    // Canonical handler calls getSuppressedDiagramAnnotationIdsForFile with the fileId
    const suppressed = getSuppressedDiagramAnnotationIdsForFile(blueprint, FILE_ID);

    // These annotations arrive from the CDF annotations fetch
    const incoming = [
      { id: "deleted-ann-id", label: "Asset A" },
      { id: "safe-ann-id", label: "Asset B" },
    ];

    const rendered = incoming.filter(
      (ann) => !isDiagramAnnotationSuppressed(suppressed, String(ann.id), FILE_ID)
    );

    expect(rendered.map((a) => a.id)).toEqual(["safe-ann-id"]);
    expect(rendered.find((a) => a.id === "deleted-ann-id")).toBeUndefined();
  });
});
