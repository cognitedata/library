import { queryReverseRelations } from "@/Blueprint/utils/relation-query";
import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";

describe("[REGRESSION] Relation query failure is never silent", () => {
  let mockClient: { instances?: { list: ReturnType<typeof vi.fn> } };

  const view = { space: "work_space", externalId: "WorkOrder", version: "1" };
  const asset = { space: "asset_space", externalId: "asset_1" };
  const linkProperty = "asset";

  beforeEach(() => {
    mockClient = {};
  });

  it("network error → error populated, instances empty (not treated as zero results)", async () => {
    mockClient.instances = {
      list: vi.fn().mockRejectedValue(new Error("ETIMEDOUT: Network timeout")),
    };

    const result = await queryReverseRelations(
      mockClient as unknown as CogniteClient,
      asset,
      view,
      linkProperty
    );

    expect(result.error).toBeDefined();
    expect(result.error?.message).toBeTruthy();
    expect(result.error?.view).toBe("WorkOrder");
    expect(result.error?.linkProperty).toBe("asset");
    expect(result.instances).toHaveLength(0);
  });

  it("403 access denied → error populated (not treated as zero results)", async () => {
    mockClient.instances = { list: vi.fn().mockRejectedValue(new Error("403 Forbidden")) };

    const result = await queryReverseRelations(
      mockClient as unknown as CogniteClient,
      asset,
      view,
      linkProperty
    );

    expect(result.error).toBeDefined();
    expect(result.instances).toHaveLength(0);
  });

  it("genuine empty (200 OK, 0 items) → error is undefined (zero relations is valid)", async () => {
    mockClient.instances = {
      list: vi.fn().mockResolvedValue({ items: [], nextCursor: undefined }),
    };

    const result = await queryReverseRelations(
      mockClient as unknown as CogniteClient,
      asset,
      view,
      linkProperty
    );

    expect(result.error).toBeUndefined();
    expect(result.instances).toHaveLength(0);
  });
});
