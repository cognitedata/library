import { cardTargetNode } from "@/Blueprint/Blueprint/card-selection";
import { describe, expect, it } from "vitest";

/**
 * Regression: "multiselecting objects shouldn't open a popup menu" (also select all, paste of
 * several shapes and bulk inserts). The card effect read `selectedNodes[0]` and never checked how
 * many shapes were selected, so a multi-selection opened the first shape's card.
 * The component-level checks live in Blueprint.test.tsx and BlueprintPage.test.tsx.
 */
describe("popup cards open for a single selected shape only", () => {
  it("opens for exactly one selected node", () => {
    const node = { id: "a" };
    expect(cardTargetNode([node])).toBe(node);
  });

  it("opens nothing for a multi-selection, however it came about", () => {
    expect(cardTargetNode([{ id: "a" }, { id: "b" }])).toBeUndefined();
    expect(cardTargetNode([{ id: "a" }, { id: "b" }, { id: "c" }])).toBeUndefined();
  });

  it("opens nothing for an empty or missing selection", () => {
    expect(cardTargetNode([])).toBeUndefined();
    expect(cardTargetNode(null)).toBeUndefined();
    expect(cardTargetNode(undefined)).toBeUndefined();
  });
});
