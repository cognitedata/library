import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import * as appSettings from "@/Blueprint/service/app-settings.service";
import { makeBlueprintDefinition, makeCanvasShape } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { resetViewDefinitionCachesForTests } from "@/utils/cdf/data-sources/view-definitions";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { queryCanvasAssetProperties } from "./queryCanvasAssetProperties";

// Ornate drags in Konva canvas dependencies; a light export stub keeps this test in happy-dom.
vi.mock("@/ornate/ornate", () => ({
  flattenOrnateExport: (nodes: unknown[] | undefined): unknown[] => nodes ?? [],
}));

// Static retry helper; stubbed to execute query functions immediately without backoff delays.
vi.mock("@/utils/cdf/dms-concurrency", () => ({
  withDmsLeafRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
}));

describe("queryCanvasAssetProperties", () => {
  let sdk: ReturnType<typeof createMockCogniteClient>;

  beforeEach(() => {
    sdk = createMockCogniteClient();
    vi.clearAllMocks();
    vi.restoreAllMocks();
  });

  it("rejects empty properties array", async () => {
    const blueprint = makeBlueprintDefinition();
    const result = await queryCanvasAssetProperties(
      { properties: [] },
      blueprint,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toMatch(/non-empty array/);
  });

  it("rejects when blueprint is missing", async () => {
    const result = await queryCanvasAssetProperties(
      { properties: ["criticalRisk"] },
      undefined,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toMatch(/No blueprint loaded/);
  });

  it("returns empty tabular result when canvas has no asset ids", async () => {
    const blueprint = makeBlueprintDefinition({ ornateShapes: [] });
    const result = await queryCanvasAssetProperties(
      { properties: ["criticalRisk"] },
      blueprint,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.text).toContain("canvasAssetCount=0");
      expect(result.text).toContain("```toon");
    }
    expect(sdk.instances.list).not.toHaveBeenCalled();
  });

  it("lists and projects asset properties for canvas-linked assets", async () => {
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [
        makeCanvasShape({
          attrs: {
            id: "shape-1",
            coreAssetExternalId: "asset-1",
            coreAssetName: "E-101",
          },
        }),
      ],
    });

    const assetView = getAppSettingsFromNode().Asset!;
    const viewKey = `${assetView.externalId}/${assetView.version}`;

    vi.mocked(sdk.instances.list).mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node",
          properties: {
            [assetView.space]: {
              [viewKey]: {
                name: "E-101",
                criticalRisk: 7,
              },
            },
          },
        },
      ],
      nextCursor: undefined,
    } as never);

    const result = await queryCanvasAssetProperties(
      { properties: ["criticalRisk"], limit: 5 },
      blueprint,
      sdk,
      getAppSettingsFromNode()
    );

    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.text).toContain("totalCount=1");
      expect(result.text).toContain("criticalRisk");
      expect(result.text).toContain("E-101");
    }
    expect(sdk.instances.list).toHaveBeenCalled();
  });

  it("matches property names against the view's definition and reports unknown ones", async () => {
    resetViewDefinitionCachesForTests(sdk);
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [makeCanvasShape({ attrs: { id: "shape-1", coreAssetExternalId: "asset-1" } })],
    });
    const assetView = getAppSettingsFromNode().Asset!;
    const viewKey = `${assetView.externalId}/${assetView.version}`;
    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [
        {
          space: assetView.space,
          externalId: assetView.externalId,
          version: assetView.version,
          implements: [],
          properties: {
            name: { type: { type: "text" } },
            corrosionRate: { type: { type: "float64" } },
          },
        },
      ],
    } as never);
    vi.mocked(sdk.instances.list).mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "plant",
          instanceType: "node",
          properties: { [assetView.space]: { [viewKey]: { name: "E-101", corrosionRate: 5 } } },
        },
      ],
      nextCursor: undefined,
    } as never);

    const result = await queryCanvasAssetProperties(
      {
        properties: ["corrosionrate", "noSuchField"],
        filterProperty: "CorrosionRate",
        filterValue: 5,
      },
      blueprint,
      sdk,
      getAppSettingsFromNode()
    );

    expect(result.ok).toBe(true);
    if (!result.ok) return;
    const data = result.data[0] as {
      columns: string[];
      rows: Array<Record<string, unknown>>;
      unknownProperties?: string[];
    };
    expect(data.columns).toContain("corrosionRate");
    expect(data.columns).not.toContain("noSuchField");
    expect(data.rows[0]?.corrosionRate).toBe(5);
    expect(data.unknownProperties).toEqual(["noSuchField"]);
    const filter = JSON.stringify(vi.mocked(sdk.instances.list).mock.calls[0]?.[0]);
    expect(filter).toContain("corrosionRate");
  });

  it("rejects a filter property the view doesn't define", async () => {
    resetViewDefinitionCachesForTests(sdk);
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [makeCanvasShape({ attrs: { id: "shape-1", coreAssetExternalId: "asset-1" } })],
    });
    const assetView = getAppSettingsFromNode().Asset!;
    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [
        {
          space: assetView.space,
          externalId: assetView.externalId,
          version: assetView.version,
          implements: [],
          properties: { name: { type: { type: "text" } } },
        },
      ],
    } as never);
    const result = await queryCanvasAssetProperties(
      { properties: ["name"], filterProperty: "zzz", filterValue: 1 },
      blueprint,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(false);
    expect(sdk.instances.list).not.toHaveBeenCalled();
  });

  it("rejects when asset view is not configured", async () => {
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [
        makeCanvasShape({
          attrs: { id: "shape-1", coreAssetExternalId: "asset-1" },
        }),
      ],
    });
    vi.spyOn(appSettings, "resolvedAppView").mockReturnValue({
      space: "",
      externalId: "",
      version: "",
    });
    const result = await queryCanvasAssetProperties(
      { properties: ["criticalRisk"] },
      blueprint,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toMatch(/Asset view is not configured/);
  });

  it("applies filter property and truncates rows to limit", async () => {
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [
        makeCanvasShape({
          attrs: { id: "shape-1", coreAssetExternalId: "asset-1" },
        }),
        makeCanvasShape({
          attrs: { id: "shape-2", coreAssetExternalId: "asset-2" },
        }),
      ],
    });

    const assetView = getAppSettingsFromNode().Asset!;
    const viewKey = `${assetView.externalId}/${assetView.version}`;

    vi.mocked(sdk.instances.list).mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node",
          properties: {
            [assetView.space]: {
              [viewKey]: {
                name: "A-1",
                criticalRisk: 3,
                parent: { externalId: "parent-1", space: "cdf_cdm" },
              },
            },
          },
        },
        {
          externalId: "asset-2",
          space: "cdf_cdm",
          instanceType: "node",
          properties: {
            [assetView.space]: {
              [viewKey]: { name: "A-2", criticalRisk: 9 },
            },
          },
        },
      ],
      nextCursor: undefined,
    } as never);

    const result = await queryCanvasAssetProperties(
      {
        properties: ["criticalRisk", "parent"],
        filterProperty: "criticalRisk",
        filterValue: 9,
        limit: 1,
      },
      blueprint,
      sdk,
      getAppSettingsFromNode()
    );

    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.text).toContain("truncated=true");
      expect(result.text).toContain("filter=criticalRisk=9");
      expect(result.text).toContain("cdf_cdm:parent-1");
    }
    expect(sdk.instances.list).toHaveBeenCalled();
  });

  it("paginates through DMS list cursors", async () => {
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [
        makeCanvasShape({
          attrs: { id: "shape-1", coreAssetExternalId: "asset-1" },
        }),
      ],
    });

    const assetView = getAppSettingsFromNode().Asset!;
    const viewKey = `${assetView.externalId}/${assetView.version}`;

    vi.mocked(sdk.instances.list)
      .mockResolvedValueOnce({
        items: [
          {
            externalId: "asset-1",
            space: "cdf_cdm",
            instanceType: "node",
            properties: {
              [assetView.space]: {
                [viewKey]: { name: "Page 1", criticalRisk: 1 },
              },
            },
          },
        ],
        nextCursor: "cursor-2",
      } as never)
      .mockResolvedValueOnce({
        items: [
          {
            externalId: "asset-1b",
            space: "cdf_cdm",
            instanceType: "node",
            properties: {
              [assetView.space]: {
                [viewKey]: { name: "Page 2", criticalRisk: 2 },
              },
            },
          },
        ],
        nextCursor: undefined,
      } as never);

    const result = await queryCanvasAssetProperties(
      { properties: ["criticalRisk"] },
      blueprint,
      sdk,
      getAppSettingsFromNode()
    );

    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.text).toContain("totalCount=2");
    }
    expect(sdk.instances.list).toHaveBeenCalledTimes(2);
  });

  it("formats relation cells and boolean filter values", async () => {
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [
        makeCanvasShape({
          attrs: { id: "shape-1", coreAssetExternalId: "asset-1" },
        }),
      ],
    });

    const assetView = getAppSettingsFromNode().Asset!;
    const viewKey = `${assetView.externalId}/${assetView.version}`;

    vi.mocked(sdk.instances.list).mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node",
          properties: {
            [assetView.space]: {
              [viewKey]: {
                name: "A-1",
                active: true,
                parent: { externalId: "parent-1" },
                meta: { nested: true },
              },
            },
          },
        },
      ],
      nextCursor: undefined,
    } as never);

    const result = await queryCanvasAssetProperties(
      {
        properties: ["active", "parent", "meta"],
        filterProperty: "active",
        filterValue: true,
      },
      blueprint,
      sdk,
      getAppSettingsFromNode()
    );

    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.text).toContain("filter=active=true");
      expect(result.text).toContain("parent-1");
      expect(result.text).toContain("nested");
    }
  });

  it("deduplicates requested properties and honors default limit", async () => {
    const blueprint = makeBlueprintDefinition({
      ornateShapes: Array.from({ length: 3 }, (_, i) =>
        makeCanvasShape({
          attrs: { id: `shape-${i}`, coreAssetExternalId: `asset-${i}` },
        })
      ),
    });

    const assetView = getAppSettingsFromNode().Asset!;
    const viewKey = `${assetView.externalId}/${assetView.version}`;

    vi.mocked(sdk.instances.list).mockResolvedValue({
      items: Array.from({ length: 3 }, (_, i) => ({
        externalId: `asset-${i}`,
        space: "cdf_cdm",
        instanceType: "node",
        properties: {
          [assetView.space]: {
            [viewKey]: { name: `Asset ${i}`, criticalRisk: i },
          },
        },
      })),
      nextCursor: undefined,
    } as never);

    const result = await queryCanvasAssetProperties(
      { properties: ["criticalRisk", "criticalRisk", "name"] },
      blueprint,
      sdk,
      getAppSettingsFromNode()
    );

    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.text).toContain("totalCount=3");
      expect(result.text).toContain("truncated=false");
    }
  });

  it("formats relation cells with externalId only and null property values", async () => {
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [
        makeCanvasShape({
          attrs: { id: "shape-1", coreAssetExternalId: "asset-1" },
        }),
      ],
    });

    const assetView = getAppSettingsFromNode().Asset!;
    const viewKey = `${assetView.externalId}/${assetView.version}`;

    vi.mocked(sdk.instances.list).mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node",
          properties: {
            [assetView.space]: {
              [viewKey]: {
                name: null,
                parent: { externalId: "rel-only" },
                notes: { foo: "bar" },
              },
            },
          },
        },
      ],
      nextCursor: undefined,
    } as never);

    const result = await queryCanvasAssetProperties(
      { properties: ["parent", "notes"] },
      blueprint,
      sdk,
      getAppSettingsFromNode()
    );

    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.text).toContain("rel-only");
      expect(result.text).toContain("foo");
      expect(result.text).toContain("bar");
    }
  });

  it("omits filter clause when filterProperty is blank", async () => {
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [
        makeCanvasShape({
          attrs: { id: "shape-1", coreAssetExternalId: "asset-1" },
        }),
      ],
    });

    const assetView = getAppSettingsFromNode().Asset!;
    const viewKey = `${assetView.externalId}/${assetView.version}`;

    vi.mocked(sdk.instances.list).mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node",
          properties: {
            [assetView.space]: {
              [viewKey]: { name: "A-1", criticalRisk: 1 },
            },
          },
        },
      ],
      nextCursor: undefined,
    } as never);

    const result = await queryCanvasAssetProperties(
      { properties: ["criticalRisk"], filterProperty: "   " },
      blueprint,
      sdk,
      getAppSettingsFromNode()
    );

    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.text).not.toContain("filter=");
    }
    expect(sdk.instances.list).toHaveBeenCalled();
  });
});
