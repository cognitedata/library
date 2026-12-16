import { describe, expect, it } from "vitest";
import {
  collapseIndices,
  deepDiff,
  diffShapeTrees,
  diffUpsertItem,
  flattenShapeTree,
  indexStoredInstances,
  tally,
} from "./compat-analysis";

describe("deepDiff", () => {
  it("treats null, undefined, a missing key and empty containers alike", () => {
    expect(deepDiff({ a: null, b: [], c: {} }, { d: undefined })).toEqual([]);
  });

  it("reports added, removed and changed leaves with their paths", () => {
    expect(
      deepDiff({ a: { b: 1, c: [1, 2] }, d: "x" }, { a: { b: 2, c: [1, 3] }, e: true })
    ).toEqual([
      { path: "a.b", kind: "changed", before: 1, after: 2 },
      { path: "a.c[1]", kind: "changed", before: 2, after: 3 },
      { path: "d", kind: "removed", before: "x" },
      { path: "e", kind: "added", after: true },
    ]);
  });

  it("matches numbers within a relative 1e-9", () => {
    expect(deepDiff(1000.0000001, 1000.0000002)).toEqual([]);
    expect(deepDiff(1, 1.001)).toHaveLength(1);
    expect(deepDiff(Number.NaN, 1)).toHaveLength(1);
  });

  it("collapses array indices of a path", () => {
    expect(collapseIndices("shapeConfig.children[12].attrs.x[0]")).toBe(
      "shapeConfig.children[].attrs.x[]"
    );
  });
});

describe("stored instances", () => {
  const recording = [
    {
      path: "instances.list",
      args: [],
      result: {
        items: [
          {
            instanceType: "node",
            space: "s",
            externalId: "n1",
            properties: { s: { "CanvasShape/v3": { x: 1, y: 2 } } },
          },
        ],
        nested: {
          edges: [
            {
              instanceType: "edge",
              space: "s",
              externalId: "e1",
              type: { space: "s", externalId: "t" },
              startNode: { space: "s", externalId: "n1" },
              endNode: { space: "s", externalId: "n2" },
            },
          ],
        },
      },
    },
    {
      path: "instances.retrieve",
      args: [],
      result: {
        items: [
          {
            instanceType: "node",
            space: "s",
            externalId: "n1",
            properties: { s: { "Other/v1": { z: 3 } } },
          },
        ],
      },
    },
    {
      path: "instancesApi.list",
      args: [],
      result: { items: [{ instanceType: "node", space: "s", externalId: "ignored" }] },
    },
  ];

  it("indexes every node and edge found in a result, merging views", () => {
    const stored = indexStoredInstances(recording);
    expect([...stored.keys()].sort()).toEqual(["s:e1", "s:n1"]);
    expect(stored.get("s:n1")?.views).toEqual({
      "CanvasShape/v3": { x: 1, y: 2 },
      "Other/v1": { z: 3 },
    });
    expect(stored.get("s:e1")?.type?.externalId).toBe("t");
  });

  it("diffs an upsert item against what is stored, ignoring properties it does not carry", () => {
    const stored = indexStoredInstances(recording);
    const item = (properties: Record<string, unknown>) => ({
      instanceType: "node" as const,
      space: "s",
      externalId: "n1",
      sources: [{ source: { externalId: "CanvasShape", version: "v3" }, properties }],
    });
    expect(diffUpsertItem(item({ x: 1 }), stored)[0].diffs).toEqual([]);
    expect(diffUpsertItem(item({ x: 5, y: undefined }), stored)[0].diffs).toEqual([
      { path: "x", kind: "changed", before: 1, after: 5 },
    ]);
    expect(diffUpsertItem({ ...item({ x: 1 }), externalId: "new" }, stored)[0].isNew).toBe(true);
  });
});

describe("shape trees", () => {
  const tree = [
    {
      className: "Group",
      attrs: { id: "g", type: "GROUP" },
      children: [{ className: "Rect", attrs: { id: "r", width: 1 } }],
    },
    { className: "Rect", attrs: { id: "r" } },
  ];

  it("flattens by id and keeps repeated ids apart", () => {
    const flat = flattenShapeTree(tree);
    expect([...flat.keys()]).toEqual(["g", "r", "r#2"]);
    expect(flat.get("g")?.childIds).toEqual(["r"]);
    expect(flat.get("r")?.parentId).toBe("g");
  });

  it("finds lost, gained and changed shapes", () => {
    const before = [
      { className: "Rect", attrs: { id: "a", width: 1 } },
      { className: "Rect", attrs: { id: "b" } },
    ];
    const after = [
      { className: "Rect", attrs: { id: "a", width: 2 } },
      { className: "Rect", attrs: { id: "c" } },
    ];
    const diffs = diffShapeTrees(before, after);
    expect(diffs.map((d) => `${d.id}:${d.kind}`)).toEqual(["a:changed", "b:lost", "c:gained"]);
    expect(diffs[0].diffs[0]).toMatchObject({ path: "attrs.width", before: 1, after: 2 });
  });

  it("tallies sorted counts", () => {
    expect(tally(["b", "a", "b"])).toEqual({ a: 1, b: 2 });
  });
});
