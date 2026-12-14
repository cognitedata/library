import { fetchInstancesFromView, paginateInstancesList } from "@/utils/cdf";
import type { CogniteClient } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";

describe("paginateInstancesList", () => {
  it("aggregates items across cursor batches and stops when nextCursor is undefined", async () => {
    const fetchPage = vi
      .fn()
      .mockResolvedValueOnce({
        items: [{ externalId: "a" }, { externalId: "b" }],
        nextCursor: "cursor-1",
      })
      .mockResolvedValueOnce({
        items: [{ externalId: "c" }],
        nextCursor: undefined,
      });

    const all = await paginateInstancesList(fetchPage);

    expect(all).toEqual([{ externalId: "a" }, { externalId: "b" }, { externalId: "c" }]);
    expect(fetchPage).toHaveBeenCalledTimes(2);
    expect(fetchPage).toHaveBeenNthCalledWith(1, undefined);
    expect(fetchPage).toHaveBeenNthCalledWith(2, "cursor-1");
  });

  it("exits after a single page when nextCursor is absent", async () => {
    const fetchPage = vi.fn().mockResolvedValue({
      items: [{ externalId: "only" }],
      nextCursor: undefined,
    });

    const all = await paginateInstancesList(fetchPage);

    expect(all).toEqual([{ externalId: "only" }]);
    expect(fetchPage).toHaveBeenCalledTimes(1);
  });
});

describe("fetchInstancesFromView pagination", () => {
  const view = { space: "s", externalId: "V", version: "v1" };

  it("follows nextCursor when paginateAll is true", async () => {
    const list = vi
      .fn()
      .mockResolvedValueOnce({
        items: [
          { externalId: "n1", space: "s", instanceType: "node", properties: {} },
          { externalId: "n2", space: "s", instanceType: "node", properties: {} },
        ],
        nextCursor: "cursor-1",
      })
      .mockResolvedValueOnce({
        items: [{ externalId: "n3", space: "s", instanceType: "node", properties: {} }],
        nextCursor: undefined,
      });

    const sdk = { instances: { list } } as unknown as CogniteClient;
    const nodes = await fetchInstancesFromView(sdk, view, { limit: 100, paginateAll: true });

    expect(nodes.map((n) => n.externalId)).toEqual(["n1", "n2", "n3"]);
    expect(list).toHaveBeenCalledTimes(2);
    expect(list.mock.calls[0][0].cursor).toBeUndefined();
    expect(list.mock.calls[1][0].cursor).toBe("cursor-1");
  });

  it("returns a single page by default (bounded top-N callers)", async () => {
    const list = vi.fn().mockResolvedValue({
      items: [{ externalId: "n1", space: "s", instanceType: "node", properties: {} }],
      nextCursor: "cursor-1",
    });

    const sdk = { instances: { list } } as unknown as CogniteClient;
    const nodes = await fetchInstancesFromView(sdk, view, { limit: 100 });

    expect(nodes).toHaveLength(1);
    expect(list).toHaveBeenCalledTimes(1);
  });
});
