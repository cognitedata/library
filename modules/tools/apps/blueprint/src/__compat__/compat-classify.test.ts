import { describe, expect, it } from "vitest";
import { indexStoredInstances } from "./compat-analysis";
import { classifyPayload, compareToBaseline, getAtPath, ruleForLeaf } from "./compat-classify";
import type { UpsertItem } from "./compat-run";

const view = { externalId: "CanvasShape", version: "v3" };

const stored = indexStoredInstances([
  {
    path: "instances.list",
    args: [],
    result: {
      items: [
        {
          instanceType: "node",
          space: "s",
          externalId: "shape",
          properties: { s: { "CanvasShape/v3": { x: 1, width: 0, shapeType: "RECT" } } },
        },
        {
          instanceType: "node",
          space: "s",
          externalId: "wrapper",
          properties: {
            s: {
              "CanvasShape/v3": {
                shapeType: "GROUP",
                shapeConfig: { attrs: { locked: true, wrapsFileId: "doc" } },
              },
            },
          },
        },
        {
          instanceType: "node",
          space: "s",
          externalId: "text",
          properties: {
            s: {
              "CanvasShape/v3": {
                shapeType: "TEXT",
                shapeConfig: {
                  attrs: { _originalAttrs: { opacity: 1, fill: "red" }, fill: "blue" },
                },
              },
            },
          },
        },
      ],
    },
  },
]);

const node = (externalId: string, properties: Record<string, unknown>): UpsertItem => ({
  instanceType: "node",
  space: "s",
  externalId,
  sources: [{ source: view, properties }],
});

const ctx = (baseline?: UpsertItem[]) => ({
  stored,
  ...(baseline
    ? { baseline: new Map(baseline.map((i) => [`${i.space}:${i.externalId}`, i])) }
    : {}),
  repairedShapeExternalIds: new Set(["linked"]),
});

describe("classifyPayload", () => {
  it("calls an item with the stored values identical", () => {
    const [finding] = classifyPayload([node("shape", { x: 1, width: 0 })], ctx());
    expect(finding.category).toBe("identical");
  });

  it("explains a broken size that was repaired", () => {
    const [finding] = classifyPayload([node("shape", { x: 1, width: 1 })], ctx());
    expect(finding).toMatchObject({ category: "repair", rule: "broken size repaired" });
  });

  it("explains the stale lock of a sheet wrapper", () => {
    const [finding] = classifyPayload(
      [node("wrapper", { shapeType: "GROUP", shapeConfig: { attrs: { wrapsFileId: "doc" } } })],
      ctx()
    );
    expect(finding).toMatchObject({
      category: "repair",
      rule: "stale lock dropped from a sheet wrapper",
    });
  });

  it("explains a dropped rule-paint base and the paint restored from it", () => {
    const findings = classifyPayload(
      [node("text", { shapeType: "TEXT", shapeConfig: { attrs: { fill: "red" } } })],
      ctx()
    );
    expect(findings.map((f) => f.category)).toEqual(["repair", "repair"]);
  });

  it("explains rule groups added to a drawing the reconcile gave some", () => {
    const edge: UpsertItem = {
      instanceType: "edge",
      space: "s",
      externalId: "edge-1",
      type: { space: "s", externalId: "shape.hasRuleGroup" },
      startNode: { space: "s", externalId: "linked" },
      endNode: { space: "s", externalId: "group" },
    };
    expect(classifyPayload([edge], ctx())[0]).toMatchObject({ category: "repair" });
    expect(
      classifyPayload([{ ...edge, startNode: { space: "s", externalId: "other" } }], ctx())[0]
        .category
    ).toBe("unverified");
  });

  it("leaves an unexplained difference unverified without a 1.1.0 payload, pre-existing when 1.1.0 writes the same, unexpected otherwise", () => {
    const item = node("shape", { x: 2, width: 0 });
    expect(classifyPayload([item], ctx())[0].category).toBe("unverified");
    expect(classifyPayload([item], ctx([node("shape", { x: 2, width: 0 })]))[0].category).toBe(
      "preexisting"
    );
    expect(classifyPayload([item], ctx([node("shape", { x: 3, width: 0 })]))[0].category).toBe(
      "unexpected"
    );
    expect(classifyPayload([item], ctx([]))[0].category).toBe("unexpected");
  });

  it("calls the harness user and the shape position equivalent", () => {
    expect(
      ruleForLeaf("DigitalBlueprint/v3", { path: "updatedBy.externalId", kind: "changed" }, {})
        ?.category
    ).toBe("equivalent");
    expect(ruleForLeaf("CanvasShape/v3", { path: "zIndex", kind: "changed" }, {})?.category).toBe(
      "equivalent"
    );
    expect(ruleForLeaf("CanvasShape/v3", { path: "x", kind: "changed" }, {})).toBeUndefined();
  });

  it("calls a dropped on/off switch of a group, bundle or rule a repair: it is view state now", () => {
    for (const [viewKey, path] of [
      ["BlueprintRuleGroupConfig/v1", "enabled"],
      ["BlueprintRuleBundleConfig/v1", "enabled"],
      ["BlueprintRule/v2", "metadata.ruleEnabled"],
    ] as const) {
      expect(ruleForLeaf(viewKey, { path, kind: "removed" }, {})?.category, viewKey).toBe("repair");
    }
    expect(
      ruleForLeaf("BlueprintRuleGroupConfig/v1", { path: "displayOrder", kind: "changed" }, {})
        ?.rule
    ).toBe("order is the position in the list, renumbered on load");
    expect(
      ruleForLeaf("BlueprintRuleGroupConfig/v1", { path: "tags", kind: "removed" }, {})
    ).toBeUndefined();
    expect(
      ruleForLeaf("BlueprintRule/v2", { path: "metadata.basis", kind: "removed" }, {})
    ).toBeUndefined();
    // The whole metadata object goes only when the switch was all it held.
    expect(
      ruleForLeaf(
        "BlueprintRule/v2",
        { path: "metadata", kind: "removed", before: { ruleEnabled: "false" } },
        {}
      )?.category
    ).toBe("repair");
    expect(
      ruleForLeaf(
        "BlueprintRule/v2",
        { path: "metadata", kind: "removed", before: { ruleEnabled: "false", basis: "x" } },
        {}
      )
    ).toBeUndefined();
  });
});

describe("compareToBaseline", () => {
  it("is a repair when 1.2.0 keeps the stored value that 1.1.0 rewrote", () => {
    const found = compareToBaseline(
      [node("shape", { x: 1, width: 0 })],
      new Map([["s:shape", node("shape", { x: 9, width: 0 })]]),
      ctx()
    );
    expect(found).toEqual([
      expect.objectContaining({ category: "repair", signature: "CanvasShape/v3:changed:x" }),
    ]);
  });

  it("is unexpected when 1.2.0 writes something neither stored nor written by 1.1.0", () => {
    const found = compareToBaseline(
      [node("shape", { x: 5, width: 0 })],
      new Map([["s:shape", node("shape", { x: 9, width: 0 })]]),
      ctx()
    );
    expect(found[0].category).toBe("unexpected");
  });

  it("lists items only one version writes", () => {
    const found = compareToBaseline(
      [node("shape", { x: 1, width: 0 }), node("brand-new", { x: 1 })],
      new Map([
        ["s:shape", node("shape", { x: 1, width: 0 })],
        ["s:wrapper", node("wrapper", {})],
        ["s:not-stored", node("not-stored", {})],
      ]),
      ctx()
    );
    expect(found.map((f) => `${f.category}: ${f.signature}`).sort()).toEqual([
      "repair: only in 1.1.0: node CanvasShape",
      "unexpected: only in 1.1.0: node CanvasShape",
      "unexpected: only in 1.2.0: node CanvasShape",
    ]);
  });
});

describe("getAtPath", () => {
  it("reads dotted paths with indices", () => {
    expect(getAtPath({ a: { b: [{ c: 7 }] } }, "a.b[0].c")).toBe(7);
    expect(getAtPath({ a: 1 }, "a.b")).toBeUndefined();
  });
});
