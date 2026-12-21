import { createMockCogniteClient } from "@/test-utils/mockClient";
import {
  BLUEPRINT_HAS_RULE_BUNDLE_EDGE,
  BLUEPRINT_RULE_VIEW,
  BLUEPRINT_SPACE,
} from "@/utils/cdf/blueprint-views";
import { describe, expect, it, vi } from "vitest";
import { chunk, deleteRefs, listAll, listEdges, retrieveNodes, src } from "./dms-io";

vi.mock("@/utils/cdf/dms-concurrency", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/dms-concurrency")>();
  return {
    ...actual,
    withDmsRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
    withDmsLeafRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
  };
});

describe("dms-io", () => {
  it("src builds a DMS view source object", () => {
    expect(src(BLUEPRINT_RULE_VIEW)).toEqual({
      type: "view",
      space: BLUEPRINT_RULE_VIEW.space,
      externalId: BLUEPRINT_RULE_VIEW.externalId,
      version: BLUEPRINT_RULE_VIEW.version,
    });
  });

  it("chunk splits arrays into fixed-size batches", () => {
    expect(chunk([1, 2, 3, 4, 5], 2)).toEqual([[1, 2], [3, 4], [5]]);
    expect(chunk([], 10)).toEqual([]);
  });

  it("listAll returns all items across cursors (>1,000)", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const page1 = Array.from({ length: 1000 }, (_, i) => ({
      space: BLUEPRINT_SPACE,
      externalId: `rule-${i}`,
    }));
    const page2 = Array.from({ length: 250 }, (_, i) => ({
      space: BLUEPRINT_SPACE,
      externalId: `rule-${1000 + i}`,
    }));

    const listSpy = vi
      .spyOn(client.instances, "list")
      .mockResolvedValueOnce({ items: page1, nextCursor: "cursor-2" } as never)
      .mockResolvedValueOnce({ items: page2 } as never);

    const items = await listAll(client, BLUEPRINT_RULE_VIEW, { matchAll: {} });

    expect(items).toHaveLength(1250);
    expect(listSpy).toHaveBeenCalledTimes(2);
    expect(listSpy.mock.calls[1]?.[0]).toMatchObject({ cursor: "cursor-2" });
  });

  it("listAll stops at the record cap", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const page1 = Array.from({ length: 600 }, (_, i) => ({
      space: BLUEPRINT_SPACE,
      externalId: `rule-${i}`,
    }));
    const page2 = Array.from({ length: 600 }, (_, i) => ({
      space: BLUEPRINT_SPACE,
      externalId: `rule-${600 + i}`,
    }));

    const listSpy = vi
      .spyOn(client.instances, "list")
      .mockResolvedValueOnce({ items: page1, nextCursor: "cursor-2" } as never)
      .mockResolvedValueOnce({ items: page2, nextCursor: "cursor-3" } as never);

    const items = await listAll(client, BLUEPRINT_RULE_VIEW, { matchAll: {} }, { cap: 1000 });

    expect(items).toHaveLength(1000);
    expect(listSpy).toHaveBeenCalledTimes(2);
  });

  it("listEdges returns all edges across cursors (>1,000) and stops at the record cap", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const makeEdges = (offset: number, count: number) =>
      Array.from({ length: count }, (_, i) => ({
        space: BLUEPRINT_SPACE,
        externalId: `edge-${offset + i}`,
        endNode: { space: BLUEPRINT_SPACE, externalId: `target-${offset + i}` },
      }));

    const listSpy = vi
      .spyOn(client.instances, "list")
      .mockResolvedValueOnce({ items: makeEdges(0, 1000), nextCursor: "c2" } as never)
      .mockResolvedValueOnce({ items: makeEdges(1000, 150) } as never);

    const allEdges = await listEdges(client, BLUEPRINT_HAS_RULE_BUNDLE_EDGE, {
      space: BLUEPRINT_SPACE,
      externalId: "bp-1",
    });
    expect(allEdges).toHaveLength(1150);
    expect(listSpy).toHaveBeenCalledTimes(2);
    expect(listSpy.mock.calls[1]?.[0]).toMatchObject({ cursor: "c2" });

    listSpy.mockReset();
    listSpy
      .mockResolvedValueOnce({ items: makeEdges(0, 1000), nextCursor: "c2" } as never)
      .mockResolvedValueOnce({ items: makeEdges(1000, 1000), nextCursor: "c3" } as never);

    const capped = await listEdges(
      client,
      BLUEPRINT_HAS_RULE_BUNDLE_EDGE,
      { in: [{ space: BLUEPRINT_SPACE, externalId: "bp-1" }] },
      { cap: 1200 }
    );
    expect(capped).toHaveLength(1200);
    expect(listSpy).toHaveBeenCalledTimes(2);
  });

  it("retrieveNodes chunks requests at 1000", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const refs = Array.from({ length: 1200 }, (_, i) => ({
      space: BLUEPRINT_SPACE,
      externalId: `node-${i}`,
    }));
    const retrieveSpy = vi
      .spyOn(client.instances, "retrieve")
      .mockResolvedValueOnce({ items: refs.slice(0, 1000) } as never)
      .mockResolvedValueOnce({ items: refs.slice(1000) } as never);

    const nodes = await retrieveNodes(client, BLUEPRINT_RULE_VIEW, refs);
    expect(nodes).toHaveLength(1200);
    expect(retrieveSpy).toHaveBeenCalledTimes(2);
    expect(retrieveSpy.mock.calls[0]?.[0].items).toHaveLength(1000);
    expect(retrieveSpy.mock.calls[1]?.[0].items).toHaveLength(200);
  });

  it("deleteRefs deletes non-empty batches and skips empty input", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const deleteSpy = vi
      .spyOn(client.instances, "delete")
      .mockResolvedValue({ items: [] } as never);

    await deleteRefs(client, []);
    expect(deleteSpy).not.toHaveBeenCalled();

    await deleteRefs(client, [{ instanceType: "edge", space: BLUEPRINT_SPACE, externalId: "e-1" }]);
    expect(deleteSpy).toHaveBeenCalledTimes(1);
  });
});
