import { TEST_EQUIPMENT_TAG, TEST_INSTANCE_SPACE } from "@/__test-utils__/genericDmFixtures";
import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  RELATION_REVERSE_CONTAINS_ANY_MAX,
  queryReverseRelations,
  queryReverseRelationsBatch,
} from "./relation-query";

describe("queryReverseRelations", () => {
  let mockClient: any;

  beforeEach(() => {
    mockClient = {} as any;
  });

  const assetRef = { space: "asset_space", externalId: "asset_1" };
  const relationView = { space: "relation_space", externalId: "WorkOrder", version: "1" };
  const linkProperty = "asset";

  describe("Success cases", () => {
    it("should query reverse relations successfully", async () => {
      const mockResponse = {
        items: [
          {
            space: "relation_space" as const,
            externalId: "wo_1",
            version: 1,
            instanceType: "node" as const,
            properties: {
              relation_space: {
                "WorkOrder/1": {
                  status: "Open",
                  priority: 1,
                  // Fan-out requires the linkProperty value to assign this WO to the queried asset
                  asset: [{ space: "asset_space", externalId: "asset_1" }],
                },
              },
            },
          },
          {
            space: "relation_space" as const,
            externalId: "wo_2",
            version: 1,
            instanceType: "node" as const,
            properties: {
              relation_space: {
                "WorkOrder/1": {
                  status: "Closed",
                  priority: 2,
                  asset: [{ space: "asset_space", externalId: "asset_1" }],
                },
              },
            },
          },
        ],
        nextCursor: undefined,
      };
      mockClient.instances = {
        list: vi.fn().mockResolvedValueOnce(mockResponse),
      };

      const result = await queryReverseRelations(
        mockClient as CogniteClient,
        assetRef,
        relationView,
        linkProperty
      );

      expect(result.error).toBeUndefined();
      expect(result.instances).toHaveLength(2);
      expect(result.instances[0]?.externalId).toBe("wo_1");
      expect(result.instances[1]?.externalId).toBe("wo_2");
    });

    it("should return empty results for no matches", async () => {
      const mockResponse = { items: [], nextCursor: undefined };
      mockClient.instances = {
        list: vi.fn().mockResolvedValueOnce(mockResponse),
      };

      const result = await queryReverseRelations(
        mockClient as CogniteClient,
        assetRef,
        relationView,
        linkProperty
      );

      expect(result.error).toBeUndefined();
      expect(result.instances).toHaveLength(0);
    });

    it("should handle pagination", async () => {
      const page1 = {
        items: [
          {
            space: "relation_space" as const,
            externalId: "wo_1",
            version: 1,
            instanceType: "node" as const,
            properties: {
              relation_space: {
                "WorkOrder/1": { asset: [{ space: "asset_space", externalId: "asset_1" }] },
              },
            },
          },
        ],
        nextCursor: "cursor_1",
      };
      const page2 = {
        items: [
          {
            space: "relation_space" as const,
            externalId: "wo_2",
            version: 1,
            instanceType: "node" as const,
            properties: {
              relation_space: {
                "WorkOrder/1": { asset: [{ space: "asset_space", externalId: "asset_1" }] },
              },
            },
          },
        ],
        nextCursor: undefined,
      };
      mockClient.instances = {
        list: vi.fn().mockResolvedValueOnce(page1).mockResolvedValueOnce(page2),
      };

      const result = await queryReverseRelations(
        mockClient as CogniteClient,
        assetRef,
        relationView,
        linkProperty
      );

      expect(result.error).toBeUndefined();
      expect(result.instances).toHaveLength(2);
      expect(mockClient.instances?.list).toHaveBeenCalledTimes(2);
    });
  });

  describe("Error cases", () => {
    it("should handle view not found error (404)", async () => {
      const error = new Error("404: View not found");
      mockClient.instances = {
        list: vi.fn().mockRejectedValueOnce(error),
      };

      const result = await queryReverseRelations(
        mockClient as CogniteClient,
        assetRef,
        relationView,
        linkProperty
      );

      expect(result.error).toBeDefined();
      expect(result.error?.message).toContain("View not found");
      expect(result.error?.view).toBe("WorkOrder");
      expect(result.error?.linkProperty).toBe("asset");
      expect(result.instances).toHaveLength(0);
    });

    it("should handle access denied error (403)", async () => {
      const error = new Error("403 Forbidden: Access denied");
      mockClient.instances = {
        list: vi.fn().mockRejectedValueOnce(error),
      };

      const result = await queryReverseRelations(
        mockClient as CogniteClient,
        assetRef,
        relationView,
        linkProperty
      );

      expect(result.error).toBeDefined();
      expect(result.error?.message).toContain("Access denied");
      expect(result.instances).toHaveLength(0);
    });

    it("should handle timeout error", async () => {
      const error = new Error("ETIMEDOUT: Connection timeout");
      mockClient.instances = {
        list: vi.fn().mockRejectedValueOnce(error),
      };

      const result = await queryReverseRelations(
        mockClient as CogniteClient,
        assetRef,
        relationView,
        linkProperty
      );

      expect(result.error).toBeDefined();
      expect(result.error?.message).toContain("timeout");
      expect(result.instances).toHaveLength(0);
    });

    it("should handle generic error", async () => {
      const error = new Error("Some unexpected error");
      mockClient.instances = {
        list: vi.fn().mockRejectedValueOnce(error),
      };

      const result = await queryReverseRelations(
        mockClient as CogniteClient,
        assetRef,
        relationView,
        linkProperty
      );

      expect(result.error).toBeDefined();
      expect(result.error?.message).toContain("Error querying view");
      expect(result.error?.view).toBe("WorkOrder");
      expect(result.instances).toHaveLength(0);
    });

    it("should distinguish genuine empty from error", async () => {
      mockClient.instances = {
        list: vi.fn().mockResolvedValueOnce({
          items: [],
          nextCursor: undefined,
        }),
      };

      const result = await queryReverseRelations(
        mockClient as CogniteClient,
        assetRef,
        relationView,
        linkProperty
      );

      // Genuine empty (200, 0 results) should NOT be an error
      expect(result.error).toBeUndefined();
      expect(result.instances).toHaveLength(0);
    });
  });

  describe("Property extraction", () => {
    it("populates name from a non-primary view bucket via mergeAllNodeViewProps", async () => {
      const mockResponse = {
        items: [
          {
            space: "relation_space" as const,
            externalId: "wo_1",
            version: 1,
            instanceType: "node" as const,
            properties: {
              cdf_cdm: {
                "CogniteDescribable/v1": {
                  name: "WO from describable bucket",
                },
              },
              relation_space: {
                "WorkOrder/1": {
                  status: "Open",
                  asset: [{ space: "asset_space", externalId: "asset_1" }],
                },
              },
            },
          },
        ],
        nextCursor: undefined,
      };
      mockClient.instances = {
        list: vi.fn().mockResolvedValueOnce(mockResponse),
      };

      const result = await queryReverseRelations(
        mockClient as CogniteClient,
        assetRef,
        relationView,
        linkProperty
      );

      expect(result.error).toBeUndefined();
      expect(result.instances).toHaveLength(1);
      expect(result.instances[0]?.properties?.name).toBe("WO from describable bucket");
    });
  });

  describe("Filter construction", () => {
    it("should pass correct filter structure to instances.list", async () => {
      mockClient.instances = {
        list: vi.fn().mockResolvedValueOnce({
          items: [],
          nextCursor: undefined,
        }),
      };

      await queryReverseRelations(
        mockClient as CogniteClient,
        assetRef,
        relationView,
        linkProperty
      );

      const callArgs = (mockClient.instances?.list as any).mock.calls[0][0];
      expect(callArgs.filter).toEqual({
        containsAny: {
          property: ["relation_space", "WorkOrder/1", "asset"],
          values: [{ space: "asset_space", externalId: "asset_1" }],
        },
      });
    });

    it("should use correct view reference in sources", async () => {
      mockClient.instances = {
        list: vi.fn().mockResolvedValueOnce({
          items: [],
          nextCursor: undefined,
        }),
      };

      await queryReverseRelations(
        mockClient as CogniteClient,
        assetRef,
        relationView,
        linkProperty
      );

      const callArgs = (mockClient.instances?.list as any).mock.calls[0][0];
      expect(callArgs.sources).toEqual([
        {
          source: {
            type: "view",
            space: "relation_space",
            externalId: "WorkOrder",
            version: "1",
          },
        },
      ]);
    });
  });
});

describe("queryReverseRelationsBatch", () => {
  let mockClient: any;

  beforeEach(() => {
    mockClient = {} as any;
  });

  const relationView = { space: "relation_space", externalId: "WorkOrder", version: "1" };
  const linkProperty = "asset";

  it("returns an empty map when no asset refs are provided", async () => {
    const result = await queryReverseRelationsBatch(
      mockClient as CogniteClient,
      [],
      relationView,
      linkProperty
    );
    expect(result.size).toBe(0);
    expect(mockClient.instances?.list).toBeUndefined();
  });

  function makeAssetRefs(count: number) {
    return Array.from({ length: count }, (_, i) => ({
      space: "asset_space",
      externalId: `asset_${i + 1}`,
    }));
  }

  function woNode(externalId: string, assetLink: { space?: string; externalId: string }) {
    return {
      space: "relation_space" as const,
      externalId,
      version: 1,
      instanceType: "node" as const,
      properties: {
        relation_space: {
          "WorkOrder/1": {
            asset: [assetLink],
          },
        },
      },
    };
  }

  function woNodeMulti(
    externalId: string,
    assetLinks: Array<{ space?: string; externalId: string }>
  ) {
    return {
      space: "relation_space" as const,
      externalId,
      version: 1,
      instanceType: "node" as const,
      properties: {
        relation_space: {
          "WorkOrder/1": {
            asset: assetLinks,
          },
        },
      },
    };
  }

  it("dedupes instance when link property lists the same asset multiple times", async () => {
    const assetRef = { space: "cdf_cdm", externalId: TEST_EQUIPMENT_TAG };
    mockClient.instances = {
      list: vi.fn().mockResolvedValue({
        items: [
          woNodeMulti("wo_1", [
            { externalId: TEST_EQUIPMENT_TAG },
            { space: "cdf_cdm", externalId: TEST_EQUIPMENT_TAG },
            { space: TEST_INSTANCE_SPACE, externalId: TEST_EQUIPMENT_TAG },
          ]),
        ],
        nextCursor: undefined,
      }),
    };

    const result = await queryReverseRelationsBatch(
      mockClient as CogniteClient,
      [assetRef],
      relationView,
      linkProperty
    );

    expect(result.get(`cdf_cdm/${TEST_EQUIPMENT_TAG}`)?.instances).toHaveLength(1);
    expect(result.get(`cdf_cdm/${TEST_EQUIPMENT_TAG}`)?.instances[0]?.externalId).toBe("wo_1");
  });

  it("chunks 150 asset refs into two DMS calls (100 + 50)", async () => {
    const assetRefs = makeAssetRefs(150);
    mockClient.instances = {
      list: vi.fn().mockResolvedValue({ items: [], nextCursor: undefined }),
    };

    const result = await queryReverseRelationsBatch(
      mockClient as CogniteClient,
      assetRefs,
      relationView,
      linkProperty
    );

    expect(mockClient.instances.list).toHaveBeenCalledTimes(2);
    const firstValues = mockClient.instances.list.mock.calls[0][0].filter.containsAny.values;
    const secondValues = mockClient.instances.list.mock.calls[1][0].filter.containsAny.values;
    expect(firstValues).toHaveLength(RELATION_REVERSE_CONTAINS_ANY_MAX);
    expect(secondValues).toHaveLength(50);
    expect(result.size).toBe(150);
    for (const a of assetRefs) {
      expect(result.has(`${a.space}/${a.externalId}`)).toBe(true);
    }
  });

  it("attributes instance when link ref has no space (externalId fallback)", async () => {
    const assetRef = { space: "cdf_cdm", externalId: "asset-42" };
    mockClient.instances = {
      list: vi.fn().mockResolvedValue({
        items: [woNode("wo_1", { externalId: "asset-42" })],
        nextCursor: undefined,
      }),
    };

    const result = await queryReverseRelationsBatch(
      mockClient as CogniteClient,
      [assetRef],
      relationView,
      linkProperty
    );

    expect(result.get("cdf_cdm/asset-42")?.error).toBeUndefined();
    expect(result.get("cdf_cdm/asset-42")?.instances).toHaveLength(1);
    expect(result.get("cdf_cdm/asset-42")?.instances[0]?.externalId).toBe("wo_1");
  });

  it("attributes instance when link ref space differs from queried asset (externalId fallback)", async () => {
    const assetRef = { space: "cdf_cdm", externalId: "asset-42" };
    mockClient.instances = {
      list: vi.fn().mockResolvedValue({
        items: [woNode("wo_1", { space: "some_other_space", externalId: "asset-42" })],
        nextCursor: undefined,
      }),
    };

    const result = await queryReverseRelationsBatch(
      mockClient as CogniteClient,
      [assetRef],
      relationView,
      linkProperty
    );

    expect(result.get("cdf_cdm/asset-42")?.instances).toHaveLength(1);
    expect(result.get("cdf_cdm/asset-42")?.instances[0]?.externalId).toBe("wo_1");
  });

  it("drops orphan instances whose link externalId matches no queried asset", async () => {
    const assetRef = { space: "asset_space", externalId: "asset_1" };
    mockClient.instances = {
      list: vi.fn().mockResolvedValue({
        items: [woNode("wo_orphan", { externalId: "asset-99" })],
        nextCursor: undefined,
      }),
    };

    const result = await queryReverseRelationsBatch(
      mockClient as CogniteClient,
      [assetRef],
      relationView,
      linkProperty
    );

    expect(result.get("asset_space/asset_1")?.instances).toHaveLength(0);
    const allInstances = [...result.values()].flatMap((r) => r.instances);
    expect(allInstances).toHaveLength(0);
  });

  it("isolates chunk errors — failed chunk gets error, succeeding chunk gets data", async () => {
    const assetRefs = makeAssetRefs(150);
    const chunk2Asset = assetRefs[100]!;
    mockClient.instances = {
      list: vi
        .fn()
        .mockRejectedValueOnce(new Error("containsAny maximum 100 elements"))
        .mockResolvedValueOnce({
          items: [
            woNode("wo_chunk2", {
              space: chunk2Asset.space,
              externalId: chunk2Asset.externalId,
            }),
          ],
          nextCursor: undefined,
        }),
    };

    const result = await queryReverseRelationsBatch(
      mockClient as CogniteClient,
      assetRefs,
      relationView,
      linkProperty
    );

    expect(result.size).toBe(150);

    for (let i = 0; i < 100; i++) {
      const key = `asset_space/asset_${i + 1}`;
      const entry = result.get(key);
      expect(entry?.error).toBeDefined();
      expect(entry?.instances).toHaveLength(0);
      expect(entry?.error === undefined && entry?.instances.length === 0).toBe(false);
    }

    const chunk2Key = `${chunk2Asset.space}/${chunk2Asset.externalId}`;
    expect(result.get(chunk2Key)?.error).toBeUndefined();
    expect(result.get(chunk2Key)?.instances).toHaveLength(1);

    for (let i = 101; i < 150; i++) {
      const key = `asset_space/asset_${i + 1}`;
      expect(result.get(key)?.error).toBeUndefined();
      expect(result.get(key)?.instances).toHaveLength(0);
    }
  });

  it("passes custom limit to DMS list calls", async () => {
    mockClient.instances = {
      list: vi.fn().mockResolvedValue({ items: [], nextCursor: undefined }),
    };

    await queryReverseRelations(
      mockClient as CogniteClient,
      { space: "asset_space", externalId: "asset_1" },
      relationView,
      linkProperty,
      25
    );

    expect(mockClient.instances.list).toHaveBeenCalledWith(expect.objectContaining({ limit: 25 }));
  });

  it("attributes instance when link property is a single object ref", async () => {
    const assetRef = { space: "cdf_cdm", externalId: "asset-1" };
    mockClient.instances = {
      list: vi.fn().mockResolvedValue({
        items: [
          {
            space: "relation_space",
            externalId: "wo_single",
            version: 1,
            instanceType: "node",
            properties: {
              relation_space: {
                "WorkOrder/1": {
                  asset: { space: "cdf_cdm", externalId: "asset-1" },
                },
              },
            },
          },
        ],
        nextCursor: undefined,
      }),
    };

    const result = await queryReverseRelationsBatch(
      mockClient as CogniteClient,
      [assetRef],
      relationView,
      linkProperty
    );

    expect(result.get("cdf_cdm/asset-1")?.instances).toHaveLength(1);
    expect(result.get("cdf_cdm/asset-1")?.instances[0]?.externalId).toBe("wo_single");
  });

  it("returns empty map for empty asset ref batch input", async () => {
    mockClient.instances = { list: vi.fn() };
    const result = await queryReverseRelationsBatch(
      mockClient as CogniteClient,
      [],
      relationView,
      linkProperty
    );
    expect(result.size).toBe(0);
    expect(mockClient.instances.list).not.toHaveBeenCalled();
  });
});
