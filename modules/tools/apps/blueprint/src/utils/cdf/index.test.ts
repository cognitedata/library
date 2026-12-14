import { describe, expect, it, vi } from "vitest";
import {
  createAndFilter,
  createEqualsFilter,
  createInFilter,
  createOrFilter,
  createRangeFilter,
  extractBooleanProperty,
  extractInstanceProps,
  extractNumberProperty,
  extractStringProperty,
  fetchAndUnwrapInstances,
  fetchInstancesFromView,
  mergeAllNodeViewProps,
  paginateInstancesList,
} from "./index";
import type { CDFNode } from "./type-guards";

describe("mergeAllNodeViewProps", () => {
  const primaryView = {
    space: "custom_space",
    externalId: "WorkOrder",
    version: "v1",
  };

  it("merges keys from all buckets; primary view wins on conflict", () => {
    const node: CDFNode = {
      externalId: "wo-1",
      space: "wo_space",
      instanceType: "node",
      properties: {
        cdf_cdm: {
          "CogniteDescribable/v1": {
            name: "From Describable",
            description: "Inherited description",
          },
        },
        custom_space: {
          "WorkOrder/v1": {
            name: "From Primary View",
            status: "Open",
          },
        },
      },
    };

    const merged = mergeAllNodeViewProps(node, primaryView);

    expect(merged.name).toBe("From Primary View");
    expect(merged.description).toBe("Inherited description");
    expect(merged.status).toBe("Open");
    expect(merged.externalId).toBe("wo-1");
    expect(merged.space).toBe("wo_space");
  });
});

describe("property extractors", () => {
  it("extractStringProperty handles null safely", () => {
    expect(extractStringProperty({ name: null }, "name", "default")).toBe("default");
    expect(extractStringProperty({ name: "Pump" }, "name")).toBe("Pump");
  });

  it("extractNumberProperty and extractBooleanProperty coerce values", () => {
    expect(extractNumberProperty({ count: "5" }, "count")).toBe(5);
    expect(extractNumberProperty({ count: "bad" }, "count", 9)).toBe(9);
    expect(extractBooleanProperty({ active: 1 }, "active")).toBe(true);
    expect(extractBooleanProperty({ active: null }, "active", false)).toBe(false);
  });
});

describe("extractInstanceProps", () => {
  const view = { space: "custom_space", externalId: "WorkOrder", version: "v1" };

  it("uses legacy property key format when primary view key is absent", () => {
    const node: CDFNode = {
      externalId: "wo-1",
      space: "wo_space",
      instanceType: "node",
      properties: {
        custom_space: {
          "custom_space:WorkOrder:v1": { status: "Open" },
        },
      },
    };
    expect(extractInstanceProps(node, view).status).toBe("Open");
  });

  it("merges numeric id from sourceId when props id is null", () => {
    const node: CDFNode = {
      externalId: "wo-1",
      space: "wo_space",
      instanceType: "node",
      id: 99,
      properties: {
        custom_space: {
          "WorkOrder/v1": { sourceId: "42", id: null },
        },
      },
    };
    expect(extractInstanceProps(node, view).id).toBe(42);
  });

  it("logs and returns node shell when view properties are missing", () => {
    const node: CDFNode = {
      externalId: "wo-2",
      space: "wo_space",
      instanceType: "node",
      properties: { other: { "Other/v1": { x: 1 } } },
    };
    const props = extractInstanceProps(node, view);
    expect(props.externalId).toBe("wo-2");
    expect(props.status).toBeUndefined();
  });
});

describe("paginateInstancesList", () => {
  it("follows nextCursor until exhausted", async () => {
    const pages = [
      { items: [{ id: 1 }], nextCursor: "c1" },
      { items: [{ id: 2 }], nextCursor: undefined },
    ];
    const fetchPage = vi.fn(async (cursor?: string) => (cursor === "c1" ? pages[1]! : pages[0]!));
    const all = await paginateInstancesList(fetchPage);
    expect(all).toEqual([{ id: 1 }, { id: 2 }]);
    expect(fetchPage).toHaveBeenCalledTimes(2);
  });
});

describe("fetchInstancesFromView", () => {
  it("requests a single page when cursor is provided", async () => {
    const sdk = {
      instances: {
        list: vi.fn(async () => ({
          items: [{ externalId: "n1", space: "s", instanceType: "node" }],
          nextCursor: "next",
        })),
      },
    };
    const nodes = await fetchInstancesFromView(
      sdk as never,
      {
        space: "s",
        externalId: "View",
        version: "v1",
      },
      { cursor: "page-2", limit: 50 }
    );
    expect(nodes).toHaveLength(1);
    expect(sdk.instances.list).toHaveBeenCalledWith(
      expect.objectContaining({ cursor: "page-2", limit: 50 })
    );
  });

  it("paginates all pages when paginateAll is true", async () => {
    const sdk = {
      instances: {
        list: vi
          .fn()
          .mockResolvedValueOnce({
            items: [{ externalId: "n1", space: "s", instanceType: "node" }],
            nextCursor: "c2",
          })
          .mockResolvedValueOnce({
            items: [{ externalId: "n2", space: "s", instanceType: "node" }],
            nextCursor: undefined,
          }),
      },
    };
    const nodes = await fetchInstancesFromView(
      sdk as never,
      {
        space: "s",
        externalId: "View",
        version: "v1",
      },
      { paginateAll: true, limit: 10 }
    );
    expect(nodes).toHaveLength(2);
  });

  it("passes filter and sort through to instances.list", async () => {
    const sdk = {
      instances: {
        list: vi.fn(async () => ({
          items: [{ externalId: "n1", space: "s", instanceType: "node" }],
          nextCursor: undefined,
        })),
      },
    };
    const filter = createEqualsFilter(["status"], "Open");
    await fetchInstancesFromView(
      sdk as never,
      { space: "s", externalId: "View", version: "v1" },
      { filter, sort: [{ property: ["name"], direction: "ascending" }] }
    );
    expect(sdk.instances.list).toHaveBeenCalledWith(
      expect.objectContaining({
        filter,
        sort: [{ property: ["name"], direction: "ascending" }],
      })
    );
  });
});

describe("fetchAndUnwrapInstances", () => {
  it("unwraps instance properties", async () => {
    const sdk = {
      instances: {
        list: vi.fn(async () => ({
          items: [
            {
              externalId: "n1",
              space: "s",
              instanceType: "node",
              properties: { s: { "View/v1": { name: "One" } } },
            },
          ],
        })),
      },
    };
    const rows = await fetchAndUnwrapInstances<{ name: string }>(sdk as never, {
      space: "s",
      externalId: "View",
      version: "v1",
    });
    expect(rows[0]).toMatchObject({ externalId: "n1", space: "s", name: "One" });
  });
});

describe("filter builders", () => {
  it("builds equals, in, range, and, and or filters", () => {
    const equals = createEqualsFilter(["status"], "Open");
    const inFilter = createInFilter(["status"], ["Open", "Closed"]);
    const range = createRangeFilter(["value"], { gte: 0, lt: 100 });
    const andFilter = createAndFilter([equals, range]);
    const orFilter = createOrFilter([equals, inFilter]);
    expect(andFilter).toEqual({ and: [equals, range] });
    expect(orFilter).toEqual({ or: [equals, inFilter] });
  });
});
