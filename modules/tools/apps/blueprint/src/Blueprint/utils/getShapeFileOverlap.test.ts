import type { CogniteOrnate } from "@/ornate";
import { describe, expect, it, vi } from "vitest";
import { getShapeFileOverlap } from "./getShapeFileOverlap";

// Konva canvas library is a static import; stubbed to control rectangle intersection logic.
vi.mock("konva", () => ({
  default: {
    Util: {
      haveIntersection: vi.fn((a: { x: number }, b: { x: number }) => a.x === b.x),
    },
  },
}));

function mockNode(
  attrs: Record<string, unknown>,
  rect: { x: number; y: number; width: number; height: number }
) {
  return {
    attrs,
    getClientRect: () => rect,
  };
}

describe("getShapeFileOverlap", () => {
  it("returns null when ornate viewer is missing", () => {
    expect(getShapeFileOverlap("shape-1")).toBeNull();
  });

  it("returns intersecting FILE_URL nodes", () => {
    const target = mockNode({ type: "RECT" }, { x: 1, y: 0, width: 10, height: 10 });
    const fileNode = mockNode({ type: "FILE_URL" }, { x: 1, y: 0, width: 20, height: 20 });
    const other = mockNode({ type: "FILE_URL" }, { x: 99, y: 0, width: 5, height: 5 });
    const skipped = mockNode(
      { type: "FILE_URL", preventSerialize: true },
      { x: 1, y: 0, width: 5, height: 5 }
    );

    const ornateViewer = {
      stage: { findOne: vi.fn().mockReturnValue(target) },
      layers: {
        main: {
          children: [fileNode, other, skipped],
        },
      },
    } as unknown as CogniteOrnate;

    const overlaps = getShapeFileOverlap("shape-1", ornateViewer);

    expect(overlaps).toEqual([fileNode]);
  });
});
