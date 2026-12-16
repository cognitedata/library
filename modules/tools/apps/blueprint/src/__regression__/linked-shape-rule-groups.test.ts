/**
 * REGRESSION: a drawing linked to an asset gets a diagram box's rule groups everywhere they are
 * resolved: evaluation (incl. filtered passes), relation badges and rule-group toggles.
 *
 * History: without a `parentFileId` linked drawings resolved to no explicit groups, toggles only
 * assigned time series groups and badges only targeted diagram boxes. Since scope is tags only, a
 * linked shape's groups are derived from tags (rule-targeting.ts) and toggles never assign.
 *
 * LOCK: the shared predicate and resolver decide; diagram boxes resolve exactly as before
 * (a box without an entry inherits its sheet's groups only).
 */
import Konva from "konva";
import { describe, expect, it } from "vitest";

import type { RuleGroup } from "@/Blueprint/typings";
import { inheritDiagramAnnotationShapeRuleGroups } from "@/Blueprint/utils/getBulkRuleGroupIds";
import {
  collectDiagramAnnotationDrawingShapeKeysFromStage,
  isDiagramAnnotationDrawingNode,
  linkedShapeKeysForRelationOverlay,
  resolveExplicitRuleGroupIdsForShape,
} from "@/Blueprint/utils/relation-badge-from-cache";
import {
  buildRuleTargeting,
  deriveShapeRuleGroups,
  ruleGroupsForShape,
} from "@/Blueprint/utils/rule-targeting";
import type { OrnateShapeObject } from "@/ornate";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";

const tsRule = makeRule({
  expression: "latest_value > 1",
  propertyBinding: [
    {
      space: "cdf_cdm",
      view: "CogniteTimeSeries",
      version: "v1",
      property: "latest_value",
      extractor: "CURRENT_VALUE",
    },
  ],
});

const ruleGroups: RuleGroup[] = [
  makeRuleGroup({ id: "rg-sheet", tags: [] }),
  makeRuleGroup({ id: "rg-pump", tags: ["pump-1"] }),
  makeRuleGroup({ id: "rg-other", tags: ["pump-2"] }),
  makeRuleGroup({ id: "rg-ts", tags: ["ts-1"], rules: [tsRule] }),
];

const shape = (attrs: { id: string } & Record<string, unknown>): OrnateShapeObject => ({
  className: "Rect",
  attrs: { name: "drawing", userGenerated: true, type: "RECT", ...attrs },
  children: [],
});

const box = shape({
  id: "ann-1-shape-file-1",
  parentFileId: "file-1",
  coreAssetExternalId: "pump-1",
});
const linked = shape({ id: "drawn-1", coreAssetExternalId: "pump-1", manualLink: "asset" });
const legacyLinked = shape({ id: "drawn-2", coreAssetExternalId: "pump-2" });
const unlinked = shape({ id: "drawn-3" });
const chip = shape({ id: "chip-1", coreTimeseriesExternalId: "ts-1" });
const tsLinked = shape({
  id: "drawn-ts",
  coreTimeseriesExternalId: "ts-1",
  manualLink: "timeseries",
});
const wrapper: OrnateShapeObject = {
  className: "Group",
  attrs: { id: "drawings-file-1", type: "GROUP", wrapsFileId: "file-1" },
  children: [linked],
};

const ornateShapes = [box, wrapper, legacyLinked, unlinked, chip, tsLinked];

describe("rule groups of linked drawings", () => {
  it("evaluation inherits a diagram box's groups for linked drawings without an entry", () => {
    const effective = inheritDiagramAnnotationShapeRuleGroups({
      ornateShapes,
      shapeRuleGroups: {},
      ruleGroups,
      ruleBundles: [],
    });
    expect(effective).toEqual({
      "ann-1-shape-file-1": ["rg-sheet"],
      "drawn-1": ["rg-sheet", "rg-pump"],
      "drawn-2": ["rg-sheet", "rg-other"],
    });
  });

  it("keeps explicit entries, for boxes and linked drawings alike", () => {
    const effective = inheritDiagramAnnotationShapeRuleGroups({
      ornateShapes,
      shapeRuleGroups: { "ann-1-shape-file-1": ["rg-pump"], "drawn-1": ["rg-other"] },
      ruleGroups,
      ruleBundles: [],
    });
    expect(effective["ann-1-shape-file-1"]).toEqual(["rg-pump"]);
    expect(effective["drawn-1"]).toEqual(["rg-other"]);
  });

  it("badges and filtered evaluation resolve a linked drawing's groups without a parentFileId", () => {
    const blueprint = makeBlueprintDefinition({ ornateShapes, ruleGroups, shapeRuleGroups: {} });
    expect(resolveExplicitRuleGroupIdsForShape(blueprint, "drawn-1", {})).toEqual([
      "rg-sheet",
      "rg-pump",
    ]);
    expect(resolveExplicitRuleGroupIdsForShape(blueprint, "ann-1-shape-file-1", {})).toEqual([
      "rg-sheet",
    ]);
    expect(resolveExplicitRuleGroupIdsForShape(blueprint, "drawn-3", {})).toEqual([]);
  });

  it("REGRESSION: a pasted drawing or text linked to a time series gets its tagged groups at once", () => {
    const pastedText = {
      className: "Text",
      attrs: {
        id: "pasted-text",
        type: "TEXT",
        name: "drawing",
        userGenerated: true,
        coreTimeseriesExternalId: "ts-1",
        manualLink: "timeseries",
      },
      children: [],
    } as unknown as OrnateShapeObject;
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [...ornateShapes, pastedText],
      ruleGroups,
      shapeRuleGroups: {},
    });
    expect(resolveExplicitRuleGroupIdsForShape(blueprint, "drawn-ts", {})).toEqual(["rg-ts"]);
    expect(resolveExplicitRuleGroupIdsForShape(blueprint, "pasted-text", {})).toEqual(["rg-ts"]);
    // Chips keep resolving the way they did: from their entry, never inherited.
    expect(resolveExplicitRuleGroupIdsForShape(blueprint, "chip-1", {})).toEqual([]);

    const stage = new Konva.Stage({ container: document.createElement("div") });
    const layer = new Konva.Layer();
    stage.add(layer);
    layer.add(new Konva.Rect(tsLinked.attrs as Konva.RectConfig));
    expect(resolveExplicitRuleGroupIdsForShape(blueprint, "drawn-ts", {}, stage)).toEqual([
      "rg-ts",
    ]);
  });

  describe("relation badge targets", () => {
    function stageWith(...nodes: Konva.Node[]) {
      const stage = new Konva.Stage({ container: document.createElement("div") });
      const layer = new Konva.Layer();
      stage.add(layer);
      layer.add(...(nodes as Konva.Shape[]));
      return stage;
    }

    const node = (s: OrnateShapeObject) => new Konva.Rect(s.attrs);

    it("include linked drawings next to diagram boxes, but no chips or unlinked drawings", () => {
      const stage = stageWith(node(box), node(linked), node(unlinked), node(chip), node(tsLinked));
      expect(collectDiagramAnnotationDrawingShapeKeysFromStage(stage).sort()).toEqual([
        "ann-1-shape-file-1",
        "drawn-1",
      ]);
      const blueprint = makeBlueprintDefinition({ ornateShapes, ruleGroups });
      expect([...linkedShapeKeysForRelationOverlay(blueprint, stage)].sort()).toEqual([
        "ann-1-shape-file-1",
        "drawn-1",
        "drawn-2",
      ]);
    });

    it("still count diagram boxes only as diagram annotations (Annotations layer)", () => {
      expect(isDiagramAnnotationDrawingNode(node(box))).toBe(true);
      expect(isDiagramAnnotationDrawingNode(node(linked))).toBe(false);
    });
  });

  describe("scope decides a linked shape's groups, not the switches", () => {
    const blueprint = { ornateShapes, ruleGroups, ruleBundles: [] };

    it("derives every linked drawing's and chip's groups from tags; diagram boxes keep none", () => {
      expect(deriveShapeRuleGroups({ ...blueprint, shapeRuleGroups: {} }, undefined)).toEqual({
        "drawn-1": ["rg-sheet", "rg-pump"],
        "drawn-2": ["rg-sheet", "rg-other"],
        "chip-1": ["rg-sheet", "rg-ts"],
        "drawn-ts": ["rg-sheet", "rg-ts"],
      });
    });

    it("gives an asset-tagged group to the drawings linked to that asset only (a foreign tag never applies)", () => {
      const targeting = buildRuleTargeting(blueprint, undefined);
      expect(ruleGroupsForShape(targeting, { kind: "asset", externalId: "pump-2" }, [])).toEqual([
        "rg-sheet",
        "rg-other",
      ]);
      expect(ruleGroupsForShape(targeting, { kind: "asset", externalId: "pump-9" }, [])).toEqual([
        "rg-sheet",
      ]);
    });

    it("turning a group off or on changes no assignments", () => {
      const derived = deriveShapeRuleGroups({ ...blueprint, shapeRuleGroups: {} }, undefined);
      const toggled = ruleGroups.map((group) => ({ ...group, enabled: !group.enabled }));
      expect(
        deriveShapeRuleGroups(
          { ...blueprint, ruleGroups: toggled, shapeRuleGroups: derived },
          undefined
        )
      ).toBe(derived);
    });

    it("keeps an unlinked shape's stored entry and returns the same object when nothing changes", () => {
      const stored = {
        "drawn-1": ["rg-sheet", "rg-pump"],
        "drawn-2": ["rg-sheet", "rg-other"],
        "chip-1": ["rg-sheet", "rg-ts"],
        "drawn-ts": ["rg-sheet", "rg-ts"],
        "drawn-3": ["rg-other"],
      };
      expect(deriveShapeRuleGroups({ ...blueprint, shapeRuleGroups: stored }, undefined)).toBe(
        stored
      );
    });
  });
});
