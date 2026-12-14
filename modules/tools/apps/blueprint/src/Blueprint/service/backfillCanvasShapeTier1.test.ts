import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CDFNode } from "@/utils/cdf";
import { BLUEPRINT_SPACE, CANVAS_SHAPE_VIEW } from "@/utils/cdf/blueprint-views";
import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  backfillCanvasShapeTier1ForBlueprint,
  listCanvasShapesForBlueprint,
  validateCanvasShapeTier1ForBlueprint,
} from "./backfillCanvasShapeTier1";

// Static concurrency helper; stubbed to execute immediately without retry sleep delays.
vi.mock("@/utils/cdf/dms-concurrency", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/dms-concurrency")>();
  return {
    ...actual,
    withDmsLeafRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
    sleep: vi.fn().mockResolvedValue(undefined),
  };
});

const viewKey = `${CANVAS_SHAPE_VIEW.externalId}/${CANVAS_SHAPE_VIEW.version}`;

function canvasShapeNode(externalId: string, viewProps: Record<string, unknown> = {}): CDFNode {
  return {
    externalId,
    space: BLUEPRINT_SPACE,
    instanceType: "node",
    properties: {
      [BLUEPRINT_SPACE]: {
        [viewKey]: {
          shapeType: "RECT",
          x: 0,
          y: 0,
          ...viewProps,
        },
      },
    },
  };
}

describe("backfillCanvasShapeTier1", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  describe("listCanvasShapesForBlueprint", () => {
    it("lists and unwraps shapes for a blueprint across pages", async () => {
      const list = vi
        .fn()
        .mockResolvedValueOnce({
          items: [
            canvasShapeNode("shape-1", { coreAssetExternalId: "a1" }),
            canvasShapeNode("shape-2", { attrsName: "label" }),
          ],
          nextCursor: "page-2",
        })
        .mockResolvedValueOnce({
          items: [canvasShapeNode("shape-3")],
          nextCursor: undefined,
        });

      const client = createMockCogniteClient({
        instances: { list } as unknown as CogniteClient["instances"],
      });

      const shapes = await listCanvasShapesForBlueprint(client, "bp-1");

      expect(list).toHaveBeenCalledTimes(2);
      expect(shapes).toHaveLength(3);
      expect(shapes[0]?.externalId).toBe("shape-1");
      expect(shapes[0]?.coreAssetExternalId).toBe("a1");
      expect(shapes[1]?.attrsName).toBe("label");
    });
  });

  describe("validateCanvasShapeTier1ForBlueprint", () => {
    it("summarizes tier1 column population and samples shapes needing backfill", async () => {
      const list = vi.fn().mockResolvedValue({
        items: [
          canvasShapeNode("needs-backfill", {
            shapeConfig: { attrs: { coreAssetExternalId: "a1", name: "drawing" } },
          }),
          canvasShapeNode("complete", {
            coreAssetExternalId: "a2",
            coreTimeseriesExternalId: "ts-1",
            attrsName: "file",
            shapeConfig: { attrs: { coreAssetExternalId: "a2", name: "file" } },
          }),
          canvasShapeNode("no-tier1"),
        ],
      });

      const client = createMockCogniteClient({
        instances: { list } as unknown as CogniteClient["instances"],
      });

      const result = await validateCanvasShapeTier1ForBlueprint(client, "bp-validate");

      expect(result).toMatchObject({
        blueprintExternalId: "bp-validate",
        viewVersion: CANVAS_SHAPE_VIEW.version,
        scanned: 3,
        withCoreAssetExternalId: 1,
        withCoreTimeseriesExternalId: 1,
        withAttrsName: 1,
        needsBackfill: 1,
        sampleNeedingBackfill: ["needs-backfill"],
      });
    });
  });

  describe("backfillCanvasShapeTier1ForBlueprint", () => {
    it("upserts shapes that need tier1 backfill", async () => {
      const list = vi.fn().mockResolvedValue({
        items: [
          canvasShapeNode("needs-backfill", {
            shapeConfig: { attrs: { coreAssetExternalId: "a1", name: "drawing" } },
          }),
          canvasShapeNode("complete", {
            coreAssetExternalId: "a1",
            attrsName: "drawing",
            shapeConfig: { attrs: { coreAssetExternalId: "a1", name: "drawing" } },
          }),
        ],
      });
      const upsert = vi.fn().mockResolvedValue({ items: [] });

      const client = createMockCogniteClient({
        instances: { list, upsert } as unknown as CogniteClient["instances"],
      });

      const result = await backfillCanvasShapeTier1ForBlueprint(client, "bp-backfill");

      expect(result).toEqual({
        scanned: 2,
        updated: 1,
        skipped: 1,
        dryRun: false,
      });
      expect(upsert).toHaveBeenCalledTimes(1);
      expect(upsert.mock.calls[0]?.[0]?.items?.[0]).toMatchObject({
        instanceType: "node",
        externalId: "needs-backfill",
        space: BLUEPRINT_SPACE,
      });
    });

    it("does not upsert when dryRun is true", async () => {
      const list = vi.fn().mockResolvedValue({
        items: [
          canvasShapeNode("needs-backfill", {
            shapeConfig: { attrs: { coreAssetExternalId: "a1", name: "drawing" } },
          }),
        ],
      });
      const upsert = vi.fn();

      const client = createMockCogniteClient({
        instances: { list, upsert } as unknown as CogniteClient["instances"],
      });

      const result = await backfillCanvasShapeTier1ForBlueprint(client, "bp-dry", { dryRun: true });

      expect(result).toEqual({
        scanned: 1,
        updated: 1,
        skipped: 0,
        dryRun: true,
      });
      expect(upsert).not.toHaveBeenCalled();
    });
  });
});
