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

describe("sidebar annotation suppression", () => {
  it("returns suppressed ids only for the matching FILE_URL shape", () => {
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
    expect([...getSuppressedDiagramAnnotationIdsForFile(blueprint, FILE_ID)]).toEqual(["ann-1"]);
    expect([...getSuppressedDiagramAnnotationIdsForFile(blueprint, OTHER_FILE_ID)]).toEqual([
      "ann-other",
    ]);
    expect(getSuppressedDiagramAnnotationIdsForFile(undefined, FILE_ID).size).toBe(0);
  });

  it("filters deleted annotation rects out of incoming annotations", () => {
    const suppressed = getSuppressedDiagramAnnotationIdsForFile(
      makeBlueprint(FILE_ID, ["deleted-ann-id"]),
      FILE_ID
    );
    const incoming = [
      { id: "deleted-ann-id", label: "Asset A" },
      { id: "safe-ann-id", label: "Asset B" },
    ];
    const rendered = incoming.filter(
      (ann) => !isDiagramAnnotationSuppressed(suppressed, String(ann.id), FILE_ID)
    );
    expect(rendered.map((a) => a.id)).toEqual(["safe-ann-id"]);
  });
});
