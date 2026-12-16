import { describe, expect, it, vi } from "vitest";
import type { BlueprintComment, BlueprintDefinition } from "../typings";
import { handleGetCanvasAssetGroups, handleGetCommentThreads } from "./blueprintToolHandlers";
import { LIST_RESULT_CAPS } from "./listTruncation";

// Ornate module drags in Konva canvas dependencies; light stub flattens tree nodes in happy-dom.
vi.mock("@/ornate/ornate", () => ({
  flattenOrnateExport: (nodes: unknown[] | undefined): unknown[] => {
    if (!nodes) return [];
    const result: unknown[] = [];
    const collect = (items: unknown[]) => {
      for (const item of items) {
        result.push(item);
        const ch = (item as { children?: unknown[] }).children;
        if (Array.isArray(ch)) collect(ch);
      }
    };
    collect(nodes);
    return result;
  },
}));

function assetNode(id: string, name: string, x: number, y: number) {
  return {
    attrs: {
      id,
      coreAssetExternalId: `ext-${id}`,
      coreAssetName: name,
      x,
      y,
    },
  };
}

function makeBlueprintWithAssets(count: number, xStep = 10): BlueprintDefinition {
  const ornateShapes = Array.from({ length: count }, (_, i) =>
    assetNode(`shape-${i}`, `P-${1000 + i}`, i * xStep, i * 5)
  ) as unknown as BlueprintDefinition["ornateShapes"];

  return {
    name: "Test BP",
    ruleGroups: [],
    ruleBundles: [],
    shapeRuleGroups: {},
    ornateShapes,
  } as unknown as BlueprintDefinition;
}

describe("list truncation in blueprint tool handlers", () => {
  it("handleGetCanvasAssetGroups caps groups at 500", () => {
    const blueprint = makeBlueprintWithAssets(600, 200);
    const result = handleGetCanvasAssetGroups({ groupBy: "spatial" }, blueprint, []);
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      groups: unknown[];
      totalCount: number;
      returnedCount: number;
      truncated: boolean;
    };
    expect(payload.groups.length).toBeLessThanOrEqual(LIST_RESULT_CAPS.getCanvasAssetGroups);
    expect(payload.totalCount).toBeGreaterThan(LIST_RESULT_CAPS.getCanvasAssetGroups);
    expect(payload.truncated).toBe(true);
    expect(payload.returnedCount).toBe(LIST_RESULT_CAPS.getCanvasAssetGroups);
  });

  it("handleGetCanvasAssetGroups includes externalId on each asset", () => {
    const blueprint = makeBlueprintWithAssets(3);
    const result = handleGetCanvasAssetGroups({}, blueprint, []);
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      groups: Array<{ assets: Array<{ name: string; externalId: string }> }>;
    };
    const assets = payload.groups.flatMap((g) => g.assets);
    expect(assets.length).toBeGreaterThan(0);
    for (const asset of assets) {
      expect(asset.externalId).toMatch(/^ext-shape-/);
    }
  });

  it("handleGetCommentThreads caps threads at 100", () => {
    const comments = new Map<string, BlueprintComment[]>();
    for (let i = 0; i < 120; i++) {
      comments.set(`shape-${i}`, [
        {
          externalId: `c-${i}`,
          text: `thread ${i}`,
          createdAt: new Date(2026, 0, i + 1).toISOString(),
          resolved: false,
        } as BlueprintComment,
      ]);
    }
    const result = handleGetCommentThreads(
      {},
      makeBlueprintWithAssets(1),
      () => comments,
      (shapeId) => shapeId
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      threads: unknown[];
      totalCount: number;
      returnedCount: number;
      truncated: boolean;
    };
    expect(payload.threads).toHaveLength(100);
    expect(payload.totalCount).toBe(120);
    expect(payload.returnedCount).toBe(100);
    expect(payload.truncated).toBe(true);
  });
});
