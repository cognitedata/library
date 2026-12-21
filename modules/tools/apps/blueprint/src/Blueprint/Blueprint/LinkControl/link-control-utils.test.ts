import type Konva from "konva";
import { describe, expect, it } from "vitest";

import { LINK_ELIGIBLE_SHAPE_TYPES, isLinkEligibleKonvaNode } from "./link-control-utils";

describe("isLinkEligibleKonvaNode", () => {
  const node = (attrs: Record<string, unknown>) => ({ attrs }) as Konva.Node;

  it("accepts eligible shape types and linked nodes, rejects ineligible unlinked nodes", () => {
    for (const type of LINK_ELIGIBLE_SHAPE_TYPES) {
      expect(isLinkEligibleKonvaNode(node({ type }))).toBe(true);
    }
    expect(isLinkEligibleKonvaNode(node({ coreAssetExternalId: "a-1" }))).toBe(true);
    expect(isLinkEligibleKonvaNode(node({ type: "TEXT" }))).toBe(true);
    expect(isLinkEligibleKonvaNode(node({ type: "GROUP" }))).toBe(false);
    expect(isLinkEligibleKonvaNode(node({}))).toBe(false);
  });
});
