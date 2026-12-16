import type { ViewReference } from "@/utils/cdf";
import { describe, expect, it } from "vitest";
import {
  type BaselineItem,
  blueprintOwnedDeletePredicate,
  loadedOnlyBaselineEntry,
  planSaveReconcile,
  withNullClears,
} from "./save-reconcile";

const SPACE = "sp";
const view = (externalId: string): ViewReference => ({ space: SPACE, externalId, version: "v1" });
const RULE = view("BlueprintRule");
const BINDING = view("BlueprintRuleBinding");
const OUTPUT = view("BlueprintRuleOutput");
const GROUP_CFG = view("BlueprintRuleGroupConfig");
const BUNDLE_CFG = view("BlueprintRuleBundleConfig");
const SHAPE_EDGE = { space: SPACE, externalId: "shape.hasRuleGroup" };
const BUNDLE_EDGE = { space: SPACE, externalId: "bundle.hasRuleGroup" };

type Item = Parameters<typeof withNullClears>[0];
const key = (item: { space?: string; externalId?: string }) => `${item.space}:${item.externalId}`;

function node(externalId: string, v: ViewReference, properties: Record<string, unknown>): Item {
  return {
    instanceType: "node",
    space: SPACE,
    externalId,
    sources: [{ source: { type: "view", ...v }, properties }],
  } as Item;
}

function edge(externalId: string, type: typeof SHAPE_EDGE, start: string, end: string): Item {
  return {
    instanceType: "edge",
    space: SPACE,
    externalId,
    type,
    startNode: { space: SPACE, externalId: start },
    endNode: { space: SPACE, externalId: end },
  } as Item;
}

const baselineOf = (items: Item[]) => new Map(items.map((i) => [key(i), JSON.stringify(i)]));

const predicate = (overrides: Partial<Parameters<typeof blueprintOwnedDeletePredicate>[0]> = {}) =>
  blueprintOwnedDeletePredicate({
    blueprintId: "bp",
    localRuleIds: new Set(["rule-1"]),
    localOutputIds: new Set(["rule-1_output"]),
    localBundleIds: new Set(["bundle-local"]),
    savedShapeExternalIds: new Set(["bp_shape_a"]),
    protectedShapeExternalIds: new Set(),
    protectedGroupIds: new Set(),
    shapeHasRuleGroupEdge: SHAPE_EDGE,
    bundleHasRuleGroupEdge: BUNDLE_EDGE,
    ruleGroupConfigView: GROUP_CFG,
    ruleBundleConfigView: BUNDLE_CFG,
    ruleBindingView: BINDING,
    ruleOutputView: OUTPUT,
    ...overrides,
  });

describe("planSaveReconcile", () => {
  it("deletes a removed shape assignment, bundle member and binding (P1, P2, P3)", () => {
    const shapeEdge = edge("bp_shrg_a_g1", SHAPE_EDGE, "bp_shape_a", "g1");
    const memberEdge = edge("bp_bndlrg_bundle-local_g1", BUNDLE_EDGE, "bundle-local", "g1");
    const bind = node("rule-1_bind_1", BINDING, { rule: { space: SPACE, externalId: "rule-1" } });
    const { deletes } = planSaveReconcile({
      baseline: baselineOf([shapeEdge, memberEdge, bind]),
      current: [],
      itemKey: key,
      canDelete: predicate(),
    });
    expect(deletes.map((d) => d.externalId).sort()).toEqual(
      ["bp_bndlrg_bundle-local_g1", "bp_shrg_a_g1", "rule-1_bind_1"].sort()
    );
  });

  it("never deletes what is not in the baseline (another user's new edge)", () => {
    const { deletes } = planSaveReconcile({
      baseline: new Map(),
      current: [],
      itemKey: key,
      canDelete: () => true,
    });
    expect(deletes).toEqual([]);
  });

  it("writes cleared properties as null and leaves sources it no longer writes alone (P4)", () => {
    const before = node("rule-1_bind_0", BINDING, { property: "p", subExtractor: "max" });
    const now = node("rule-1_bind_0", BINDING, { property: "p" });
    const { clears, deletes } = planSaveReconcile({
      baseline: baselineOf([before]),
      current: [now],
      itemKey: key,
      canDelete: () => true,
    });
    expect(deletes).toEqual([]);
    const cleared = clears.get(key(now));
    expect(cleared).toEqual({ "sp/BlueprintRuleBinding/v1": ["subExtractor"] });
    const written = withNullClears(now, cleared ?? {}) as {
      sources: Array<{ properties: Record<string, unknown> }>;
    };
    expect(written.sources[0].properties).toEqual({ property: "p", subExtractor: null });
  });

  it("never clears createdBy, isArchived, lastOpened or zIndex", () => {
    const before = node("x", RULE, { createdBy: "u", name: "a", zIndex: 3 });
    const now = node("x", RULE, { name: "a" });
    const { clears } = planSaveReconcile({
      baseline: baselineOf([before]),
      current: [now],
      itemKey: key,
      canDelete: () => true,
    });
    expect(clears.size).toBe(0);
  });

  it("never clears a shape size Konva leaves out at its default (strokeWidth 2, width/height 0)", () => {
    const before = node("bp_shape_a", view("CanvasShape"), {
      strokeWidth: 2,
      width: 0,
      height: 0,
      stroke: "red",
    });
    const now = node("bp_shape_a", view("CanvasShape"), {});
    const { clears } = planSaveReconcile({
      baseline: baselineOf([before]),
      current: [now],
      itemKey: key,
      canDelete: () => true,
    });
    expect([...clears.values()]).toEqual([{ "sp/CanvasShape/v1": ["stroke"] }]);
  });

  it("deletes a legacy id the load read, but never clears it", () => {
    const legacy = {
      instanceType: "node" as const,
      space: SPACE,
      externalId: "rule-1_binding_pressure",
      sources: [{ source: BINDING, properties: { rule: { space: SPACE, externalId: "rule-1" } } }],
    };
    const { deletes } = planSaveReconcile({
      baseline: new Map([[key(legacy), loadedOnlyBaselineEntry(legacy)]]),
      current: [],
      itemKey: key,
      canDelete: predicate(),
    });
    expect(deletes.map((d) => d.externalId)).toEqual(["rule-1_binding_pressure"]);
  });
});

describe("blueprintOwnedDeletePredicate", () => {
  const parse = (item: Item) => JSON.parse(JSON.stringify(item)) as BaselineItem;

  it("only deletes edges of shapes the save writes and that are not protected", () => {
    const can = predicate({ protectedShapeExternalIds: new Set(["bp_shape_kept"]) });
    expect(can(parse(edge("e1", SHAPE_EDGE, "bp_shape_a", "g1")))).toBe(true);
    // A shape missing from the export keeps its edges.
    expect(can(parse(edge("e2", SHAPE_EDGE, "bp_shape_missing", "g1")))).toBe(false);
    expect(
      predicate({
        savedShapeExternalIds: new Set(["bp_shape_kept"]),
        protectedShapeExternalIds: new Set(["bp_shape_kept"]),
      })(parse(edge("e3", SHAPE_EDGE, "bp_shape_kept", "g1")))
    ).toBe(false);
  });

  it("never deletes library bundle members, library bindings or unchecked groups' links", () => {
    const can = predicate({ protectedGroupIds: new Set(["g-unchecked"]) });
    expect(can(parse(edge("m", BUNDLE_EDGE, "bundle-library", "g1")))).toBe(false);
    expect(
      can(parse(node("lib_bind_0", BINDING, { rule: { space: SPACE, externalId: "rule-lib" } })))
    ).toBe(false);
    expect(can(parse(edge("e", SHAPE_EDGE, "bp_shape_a", "g-unchecked")))).toBe(false);
    expect(
      can(
        parse(
          node("bp_rgcfg_g-unchecked", GROUP_CFG, {
            blueprint: { space: SPACE, externalId: "bp" },
            ruleGroup: { space: SPACE, externalId: "g-unchecked" },
          })
        )
      )
    ).toBe(false);
  });

  it("never deletes another blueprint's configs or a rule node", () => {
    const can = predicate();
    expect(
      can(
        parse(
          node("other_rgcfg_g1", GROUP_CFG, {
            blueprint: { space: SPACE, externalId: "other" },
            ruleGroup: { space: SPACE, externalId: "g1" },
          })
        )
      )
    ).toBe(false);
    expect(can(parse(node("rule-1", RULE, { name: "r" })))).toBe(false);
    expect(can(parse(node("rule-1_output", OUTPUT, {})))).toBe(true);
    expect(can(parse(node("rule-lib_output", OUTPUT, {})))).toBe(false);
  });
});
