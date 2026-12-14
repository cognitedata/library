import {
  queryReverseRelations,
  queryReverseRelationsBatch,
} from "@/Blueprint/utils/relation-query";
/**
 * [REGRESSION] Relation query failures are never silent
 *
 * Invariant: When a reverse relation query fails for ANY reason (network, auth, missing view,
 * bad property), the failure MUST be surfaced via RelationQueryResult.error — populated with
 * message, view, and linkProperty. An empty result from a FAILED query must NEVER be treated
 * as "zero relations found." Only a successful 200 with 0 items should produce `error: undefined`.
 */
import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";

describe("[REGRESSION] Relation query failure is never silent", () => {
  let mockClient: any;

  const view = { space: "work_space", externalId: "WorkOrder", version: "1" };
  const asset = { space: "asset_space", externalId: "asset_1" };
  const linkProperty = "asset";

  beforeEach(() => {
    mockClient = {} as Partial<CogniteClient>;
  });

  describe("queryReverseRelations — single asset", () => {
    it("network error → error populated, instances empty (not treated as zero results)", async () => {
      mockClient.instances = {
        list: vi.fn().mockRejectedValue(new Error("ETIMEDOUT: Network timeout")),
      };

      const result = await queryReverseRelations(mockClient, asset, view, linkProperty);

      expect(result.error).toBeDefined();
      expect(result.error?.message).toBeTruthy();
      expect(result.error?.view).toBe("WorkOrder");
      expect(result.error?.linkProperty).toBe("asset");
      expect(result.instances).toHaveLength(0);
    });

    it("404 view not found → error populated (not treated as zero results)", async () => {
      mockClient.instances = { list: vi.fn().mockRejectedValue(new Error("404: View not found")) };

      const result = await queryReverseRelations(mockClient, asset, view, linkProperty);

      expect(result.error).toBeDefined();
      expect(result.error?.view).toBe("WorkOrder");
      expect(result.error?.linkProperty).toBe("asset");
      expect(result.instances).toHaveLength(0);
    });

    it("403 access denied → error populated (not treated as zero results)", async () => {
      mockClient.instances = { list: vi.fn().mockRejectedValue(new Error("403 Forbidden")) };

      const result = await queryReverseRelations(mockClient, asset, view, linkProperty);

      expect(result.error).toBeDefined();
      expect(result.instances).toHaveLength(0);
    });

    it("genuine empty (200 OK, 0 items) → error is undefined (zero relations is valid)", async () => {
      mockClient.instances = {
        list: vi.fn().mockResolvedValue({ items: [], nextCursor: undefined }),
      };

      const result = await queryReverseRelations(mockClient, asset, view, linkProperty);

      // Empty result from a SUCCESSFUL query is NOT an error
      expect(result.error).toBeUndefined();
      expect(result.instances).toHaveLength(0);
    });

    it("error result has all three required fields: message, view, linkProperty", async () => {
      mockClient.instances = { list: vi.fn().mockRejectedValue(new Error("Bad request")) };

      const result = await queryReverseRelations(mockClient, asset, view, linkProperty);

      expect(result.error).toMatchObject({
        message: expect.any(String),
        view: expect.any(String),
        linkProperty: expect.any(String),
      });
      // None of the fields may be empty string
      expect(result.error?.message.length).toBeGreaterThan(0);
      expect(result.error?.view.length).toBeGreaterThan(0);
      expect(result.error?.linkProperty.length).toBeGreaterThan(0);
    });

    it("error result never has instances populated alongside error", async () => {
      mockClient.instances = { list: vi.fn().mockRejectedValue(new Error("DMS error")) };

      const result = await queryReverseRelations(mockClient, asset, view, linkProperty);

      // When error is set, instances must be empty — never partial data + error
      expect(result.error).toBeDefined();
      expect(result.instances).toEqual([]);
    });
  });

  describe("queryReverseRelationsBatch — multiple assets", () => {
    const assets = [
      { space: "asset_space", externalId: "asset_1" },
      { space: "asset_space", externalId: "asset_2" },
      { space: "asset_space", externalId: "asset_3" },
    ];

    it("batch error → ALL requested assets get error populated (none silently empty)", async () => {
      mockClient.instances = { list: vi.fn().mockRejectedValue(new Error("View not found")) };

      const resultMap = await queryReverseRelationsBatch(mockClient, assets, view, linkProperty);

      // Every requested asset must have an error — no silent empty
      for (const a of assets) {
        const key = `${a.space}/${a.externalId}`;
        const result = resultMap.get(key);
        expect(result).toBeDefined();
        expect(result?.error).toBeDefined();
        expect(result?.error?.view).toBe("WorkOrder");
        expect(result?.instances).toHaveLength(0);
      }
    });

    it("batch success with some assets having zero results → error is undefined for all", async () => {
      const asset1Key = "asset_space/asset_1";
      const mockResponse = {
        items: [
          {
            space: "work_space",
            externalId: "wo_1",
            version: 1,
            instanceType: "node" as const,
            properties: {
              work_space: {
                "WorkOrder/1": {
                  asset: [{ space: "asset_space", externalId: "asset_1" }],
                },
              },
            },
          },
        ],
        nextCursor: undefined,
      };
      mockClient.instances = { list: vi.fn().mockResolvedValue(mockResponse) };

      const resultMap = await queryReverseRelationsBatch(mockClient, assets, view, linkProperty);

      // asset_1 gets the work order
      expect(resultMap.get(asset1Key)?.error).toBeUndefined();
      expect(resultMap.get(asset1Key)?.instances).toHaveLength(1);

      // asset_2 and asset_3 get zero results — but still NO error (genuine empty)
      expect(resultMap.get("asset_space/asset_2")?.error).toBeUndefined();
      expect(resultMap.get("asset_space/asset_2")?.instances).toHaveLength(0);
      expect(resultMap.get("asset_space/asset_3")?.error).toBeUndefined();
      expect(resultMap.get("asset_space/asset_3")?.instances).toHaveLength(0);
    });

    it("empty asset list returns empty map without DMS call", async () => {
      mockClient.instances = { list: vi.fn() };

      const resultMap = await queryReverseRelationsBatch(mockClient, [], view, linkProperty);

      expect(resultMap.size).toBe(0);
      expect(mockClient.instances.list).not.toHaveBeenCalled();
    });

    it("batch result map contains all requested asset keys regardless of match count", async () => {
      mockClient.instances = {
        list: vi.fn().mockResolvedValue({ items: [], nextCursor: undefined }),
      };

      const resultMap = await queryReverseRelationsBatch(mockClient, assets, view, linkProperty);

      // All 3 assets must be present in the result map
      expect(resultMap.size).toBe(3);
      for (const a of assets) {
        expect(resultMap.has(`${a.space}/${a.externalId}`)).toBe(true);
      }
    });
  });

  describe("Error vs empty: the critical distinction", () => {
    it("failed query produces {instances:[], error:{...}} — never {instances:[], error:undefined}", async () => {
      mockClient.instances = {
        list: vi.fn().mockRejectedValue(new Error("500 Internal Server Error")),
      };

      const result = await queryReverseRelations(mockClient, asset, view, linkProperty);

      // This is the core invariant: empty instances WITHOUT error = "zero entities found"
      // Empty instances WITH error = "query failed" — these two states must never be confused
      const emptyNoError = result.instances.length === 0 && result.error === undefined;
      const emptyWithError = result.instances.length === 0 && result.error !== undefined;

      expect(emptyNoError).toBe(false);
      expect(emptyWithError).toBe(true);
    });

    it("successful query with 0 results produces {instances:[], error:undefined} — never {instances:[], error:{...}}", async () => {
      mockClient.instances = {
        list: vi.fn().mockResolvedValue({ items: [], nextCursor: undefined }),
      };

      const result = await queryReverseRelations(mockClient, asset, view, linkProperty);

      const emptyNoError = result.instances.length === 0 && result.error === undefined;
      const emptyWithError = result.instances.length === 0 && result.error !== undefined;

      expect(emptyNoError).toBe(true);
      expect(emptyWithError).toBe(false);
    });
  });
});
