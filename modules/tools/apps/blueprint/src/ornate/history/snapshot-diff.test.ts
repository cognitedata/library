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
  it("reports no change for identical snapshots or runtime-only attrs", () => {
    expect(isEmptyDiff(diffSnapshots(snap(rect("a")), snap(rect("a"))))).toBe(true);
    expect(
      isEmptyDiff(
        diffSnapshots(
          snap(rect("a")),
          snap(rect("a", { visible: false, draggable: true, listening: false }))
        )
      )
    ).toBe(true);
  });

  it("detects add, remove, change, and reorder", () => {
    const a = snap(rect("a"), rect("b"));
    const b = snap(rect("b", { x: 5 }), rect("a"), rect("c"));
    const d = diffSnapshots(a, b);
    expect(d.nodes.get("c")?.kind).toBe("add");
    expect(d.nodes.get("b")?.kind).toBe("change");
    expect(d.order.get("layer:main")?.after).toEqual(["b", "a", "c"]);
    expect(diffSnapshots(b, a).nodes.get("c")?.kind).toBe("remove");
  });

  it("inverts and composes diffs", () => {
    const a = snap(rect("a"));
    const b = snap(rect("a", { x: 5 }));
    const c = snap(rect("a", { x: 9 }));

    const inv = invertDiff(diffSnapshots(a, b)).nodes.get("a");
    expect(inv?.kind === "change" && inv.attrs.x).toEqual({ before: 5, after: 0 });

    const composed = composeDiffs(diffSnapshots(a, b), diffSnapshots(b, c)).nodes.get("a");
    expect(composed?.kind === "change" && composed.attrs.x).toEqual({ before: 0, after: 9 });
    expect(isEmptyDiff(composeDiffs(diffSnapshots(a, b), diffSnapshots(b, a)))).toBe(true);
  });
});
