import type { BlueprintDefinition } from "@/Blueprint/typings";
import { createBlueprintHistoryAdapter } from "@/Blueprint/utils/canvas-history-adapter";
import type { CogniteOrnate } from "@/ornate/ornate";
import { makeBlueprintDefinition, makeRuleGroup } from "@/test-utils/factories";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { createAnnotationUpdateSource } from "./annotation-source";
import { applyBlueprintUpdates, checkBlueprintUpdates } from "./blueprint-updates";
import {
  type TestAnnotation,
  addTestSheet,
  boxIdsOf,
  createTestCanvas,
  fakeCdfReads,
  hydrateTestBox,
} from "./test-fixtures";

const FILE_A = "068-195-0406_Rev5.pdf";

describe("blueprint updates", () => {
  let ornate: CogniteOrnate;
  let blueprint: BlueprintDefinition;

  beforeEach(() => {
    ornate = createTestCanvas("blueprint-updates-host");
    blueprint = makeBlueprintDefinition({
      externalId: "bp-1",
      ruleGroups: [makeRuleGroup({ id: "g-all" }), makeRuleGroup({ id: "g-p1", tags: ["P-1"] })],
      shapeRuleGroups: {},
    });
    ornate.history.setAdapter(
      createBlueprintHistoryAdapter({
        getShapeRuleGroups: () => blueprint.shapeRuleGroups,
        updateShapeRuleGroups: (updater) => {
          blueprint = { ...blueprint, shapeRuleGroups: updater(blueprint.shapeRuleGroups) };
        },
      })
    );
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("checks and applies added and removed annotations in one undoable step", async () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE_A });
    hydrateTestBox(ornate, sheet, { edge: "kept" });
    hydrateTestBox(ornate, sheet, { edge: "gone", x: 0.7 });
    ornate.history.rebase();

    const source = createAnnotationUpdateSource(
      fakeCdfReads({
        [FILE_A]: [{ edge: "kept" }, { edge: "new", x: 0.2, asset: "P-1" }] as TestAnnotation[],
      })
    );
    const report = await checkBlueprintUpdates([source], {
      ornate,
      blueprint,
      scope: {},
      signal: new AbortController().signal,
    });
    expect(report.sheets).toHaveLength(1);

    await applyBlueprintUpdates({
      ornate,
      sheets: report.sheets,
      sources: [source],
      getBlueprint: () => blueprint,
      commitBlueprint: (update) => {
        blueprint = update(blueprint);
      },
    });
    expect(boxIdsOf(ornate, "sheet-a")).toEqual([
      "sheet-a-kept-shape-sheet-a",
      "sheet-a-new-shape-sheet-a",
    ]);
    ornate.history.undo();
    expect(boxIdsOf(ornate, "sheet-a")).toEqual([
      "sheet-a-gone-shape-sheet-a",
      "sheet-a-kept-shape-sheet-a",
    ]);
  });
});
