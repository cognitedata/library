import type { CogniteClient } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";
import { queryReverseRelations } from "./relation-query";

describe("queryReverseRelations", () => {
  const assetRef = { space: "asset_space", externalId: "asset_1" };
  const relationView = { space: "relation_space", externalId: "WorkOrder", version: "1" };

  it("queries and paginates reverse relations", async () => {
    const item = (externalId: string) => ({
      space: "relation_space" as const,
      externalId,
      version: 1,
      instanceType: "node" as const,
      properties: {
        relation_space: {
          "WorkOrder/1": { asset: [{ space: "asset_space", externalId: "asset_1" }] },
        },
      },
    });
    const list = vi
      .fn()
      .mockResolvedValueOnce({ items: [item("wo_1")], nextCursor: "c1" })
      .mockResolvedValueOnce({ items: [item("wo_2")], nextCursor: undefined });
    const client = { instances: { list } } as unknown as CogniteClient;

    const result = await queryReverseRelations(client, assetRef, relationView, "asset");
    expect(result.error).toBeUndefined();
    expect(result.instances.map((i) => i.externalId)).toEqual(["wo_1", "wo_2"]);
    expect(list).toHaveBeenCalledTimes(2);
  });

  it("returns empty instances when no matches exist", async () => {
    const client = {
      instances: { list: vi.fn().mockResolvedValueOnce({ items: [], nextCursor: undefined }) },
    } as unknown as CogniteClient;
    const result = await queryReverseRelations(client, assetRef, relationView, "asset");
    expect(result.error).toBeUndefined();
    expect(result.instances).toHaveLength(0);
  });
});
