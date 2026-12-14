import { describe, expect, it } from "vitest";

import type { OrnateExport } from "../ornate";

import {
  buildSnapshot,
  composeDiffs,
  diffSnapshots,
  invertDiff,
  isEmptyDiff,
} from "./snapshot-diff";

const rect = (id: string, attrs: Record<string, unknown> = {}) => ({
  className: "Rect",
  attrs: { id, type: "RECT", x: 0, y: 0, ...attrs },
  children: [],
});

const snap = (...objs: ReturnType<typeof rect>[]) =>
  buildSnapshot({ main: objs as unknown as OrnateExport });

describe("snapshot-diff", () => {
  it("reports no change for identical snapshots", () => {
    expect(isEmptyDiff(diffSnapshots(snap(rect("a")), snap(rect("a"))))).toBe(true);
  });

  it("ignores runtime-only attrs (visible, draggable, listening)", () => {
    const a = snap(rect("a"));
    const b = snap(rect("a", { visible: false, draggable: true, listening: false }));
    expect(isEmptyDiff(diffSnapshots(a, b))).toBe(true);
  });

  it("detects add / remove / change / reorder", () => {
    const a = snap(rect("a"), rect("b"));
    const b = snap(rect("b", { x: 5 }), rect("a"), rect("c"));
    const d = diffSnapshots(a, b);
    expect(d.nodes.get("c")?.kind).toBe("add");
    const change = d.nodes.get("b");
    expect(change?.kind).toBe("change");
    expect(d.nodes.has("a")).toBe(false);
    expect(d.order.get("layer:main")?.after).toEqual(["b", "a", "c"]);
    expect(diffSnapshots(b, a).nodes.get("c")?.kind).toBe("remove");
  });

  it("invert swaps before and after", () => {
    const a = snap(rect("a"));
    const b = snap(rect("a", { x: 9 }));
    const inv = invertDiff(diffSnapshots(a, b));
    const c = inv.nodes.get("a");
    expect(c?.kind === "change" && c.attrs.x).toEqual({ before: 9, after: 0 });
  });

  it("composes A->B and B->C into A->C", () => {
    const a = snap(rect("a"));
    const b = snap(rect("a", { x: 5 }));
    const c = snap(rect("a", { x: 9 }));
    const composed = composeDiffs(diffSnapshots(a, b), diffSnapshots(b, c));
    const n = composed.nodes.get("a");
    expect(n?.kind === "change" && n.attrs.x).toEqual({ before: 0, after: 9 });
  });

  it("compose drops changes that cancel out", () => {
    const a = snap(rect("a"));
    const b = snap(rect("a", { x: 5 }));
    const composed = composeDiffs(diffSnapshots(a, b), diffSnapshots(b, a));
    expect(isEmptyDiff(composed)).toBe(true);
  });

  it("compose add + remove cancels, add + change folds into add", () => {
    const empty = snap();
    const withA = snap(rect("a"));
    const withA5 = snap(rect("a", { x: 5 }));
    expect(
      isEmptyDiff(composeDiffs(diffSnapshots(empty, withA), diffSnapshots(withA, empty)))
    ).toBe(true);
    const folded = composeDiffs(diffSnapshots(empty, withA), diffSnapshots(withA, withA5));
    const n = folded.nodes.get("a");
    expect(n?.kind === "add" && n.after.attrs.x).toBe(5);
  });

  it("tracks nested group children and parent changes", () => {
    const group = (children: ReturnType<typeof rect>[]) => ({
      className: "Group",
      attrs: { id: "g", type: "GROUP" },
      children,
    });
    const a = buildSnapshot({
      main: [group([rect("a")]), rect("b")] as unknown as OrnateExport,
    });
    const b = buildSnapshot({
      main: [group([]), rect("b"), rect("a")] as unknown as OrnateExport,
    });
    const d = diffSnapshots(a, b);
    const moved = d.nodes.get("a");
    expect(moved?.kind === "change" && moved.parent).toEqual({
      before: "g",
      after: "layer:main",
    });
  });

  it("falls back to positional keys for nodes without an id", () => {
    const s = buildSnapshot({
      main: [
        { className: "Rect", attrs: { type: "RECT" }, children: [] },
      ] as unknown as OrnateExport,
    });
    expect([...s.nodes.keys()][0]).toBe("@layer:main#0:Rect");
  });
  it("records a type change under one key as an invertible replace", () => {
    const doc = { className: "Group", attrs: { id: "d", type: "FILE_URL", x: 0 }, children: [] };
    const group = { className: "Group", attrs: { id: "d", type: "GROUP" }, children: [] };
    const a = buildSnapshot({ main: [doc] as unknown as OrnateExport });
    const b = buildSnapshot({ main: [group] as unknown as OrnateExport });

    const d = diffSnapshots(a, b);
    const change = d.nodes.get("d");
    expect(change?.kind).toBe("replace");

    const inverse = invertDiff(d).nodes.get("d");
    expect(inverse?.kind === "replace" && inverse.after.attrs.type).toBe("FILE_URL");
    expect(inverse?.kind === "replace" && inverse.before.attrs.type).toBe("GROUP");
  });

  it("composes replace steps", () => {
    const mk = (type: string) => ({
      className: "Group",
      attrs: { id: "d", type },
      children: [],
    });
    const s1 = buildSnapshot({ main: [mk("FILE_URL")] as unknown as OrnateExport });
    const s2 = buildSnapshot({ main: [mk("GROUP")] as unknown as OrnateExport });
    const s3 = buildSnapshot({ main: [] as unknown as OrnateExport });
    const composed = composeDiffs(diffSnapshots(s1, s2), diffSnapshots(s2, s3));
    const c = composed.nodes.get("d");
    expect(c?.kind === "remove" && c.before.attrs.type).toBe("FILE_URL");
  });
});
