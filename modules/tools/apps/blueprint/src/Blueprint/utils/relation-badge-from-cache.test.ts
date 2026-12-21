import type { BlueprintDefinition } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";
import {
  linkedShapeKeysFromBlueprintExport,
  resolveAssetRefForShapeKeyFromBlueprint,
} from "./relation-badge-from-cache";

describe("relation-badge-from-cache", () => {
  it("extracts linked shape keys and resolves asset refs from blueprint export", () => {
    const bp = {
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetSpace: "sp" },
          children: [],
        },
        {
          className: "Rect",
          attrs: { id: "shape-b" },
          children: [],
        },
      ],
    } as unknown as BlueprintDefinition;

    expect(linkedShapeKeysFromBlueprintExport(bp)).toEqual(new Set(["shape-a"]));
    expect(resolveAssetRefForShapeKeyFromBlueprint(bp, "shape-a")).toEqual({
      space: "sp",
      externalId: "asset-1",
    });
    expect(resolveAssetRefForShapeKeyFromBlueprint(bp, "shape-b")).toBeNull();
  });
});
