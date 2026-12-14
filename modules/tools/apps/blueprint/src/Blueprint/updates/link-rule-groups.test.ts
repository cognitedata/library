import { createKonvaStage } from "@/test-utils/konva-mock";
import Konva from "konva";
import { describe, expect, it } from "vitest";

import { createLinkedRuleGroupTracker, withRuleGroups } from "./link-rule-groups";

describe("createLinkedRuleGroupTracker", () => {
  const setUp = () => {
    const { stage } = createKonvaStage();
    const layer = new Konva.Layer();
    stage.add(layer);
    const box = new Konva.Rect({ id: "box-1", coreAssetExternalId: "P-1A" });
    layer.add(box);
    const tracker = createLinkedRuleGroupTracker();
    tracker.record(
      [{ shapeKey: "box-1", linkAttr: "coreAssetExternalId", before: "P-1", after: "P-1A" }],
      { "box-1": ["g-all", "g-p1"] },
      { "box-1": ["g-all", "g-p1a"] }
    );
    return { stage, box, tracker };
  };

  it("gives a box the rule groups of the link undo or redo left it with", () => {
    const { stage, box, tracker } = setUp();

    box.setAttr("coreAssetExternalId", "P-1");
    expect(tracker.reconcile(stage, { "box-1": ["g-all", "g-p1a"] })).toEqual(
      new Map([["box-1", ["g-all", "g-p1"]]])
    );

    box.setAttr("coreAssetExternalId", "P-1A");
    expect(tracker.reconcile(stage, { "box-1": ["g-all", "g-p1"] })).toEqual(
      new Map([["box-1", ["g-all", "g-p1a"]]])
    );
  });

  it("leaves boxes alone whose groups already match, were edited since, or are gone", () => {
    const { stage, box, tracker } = setUp();

    expect(tracker.reconcile(stage, { "box-1": ["g-all", "g-p1a"] }).size).toBe(0);
    box.setAttr("coreAssetExternalId", "P-1");
    expect(tracker.reconcile(stage, { "box-1": ["g-edited"] }).size).toBe(0);
    box.destroy();
    expect(tracker.reconcile(stage, { "box-1": ["g-all", "g-p1a"] }).size).toBe(0);
  });

  it("does not track a re-link that kept the same rule groups", () => {
    const tracker = createLinkedRuleGroupTracker();
    tracker.record(
      [{ shapeKey: "box-1", linkAttr: "coreAssetExternalId", before: "P-1", after: "P-2" }],
      { "box-1": ["g-all"] },
      { "box-1": ["g-all"] }
    );
    expect(tracker.size).toBe(0);
  });
});

describe("withRuleGroups", () => {
  it("sets and removes entries without touching the others", () => {
    expect(
      withRuleGroups(
        { a: ["g1"], b: ["g2"], c: ["g3"] },
        new Map([
          ["a", ["g9"]],
          ["b", undefined],
          ["d", []],
        ])
      )
    ).toEqual({ a: ["g9"], c: ["g3"] });
    expect(withRuleGroups(undefined, new Map([["a", ["g1"]]]))).toEqual({ a: ["g1"] });
  });
});
