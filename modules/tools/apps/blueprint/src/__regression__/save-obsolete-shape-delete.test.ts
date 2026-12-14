import { FakeDms } from "@/test-utils/fake-dms";
import { BP, flatIds, makeService, richBlueprint } from "@/test-utils/save-fixtures";
import { describe, expect, it, vi } from "vitest";

// No retry waits: the code under test calls DMS through these wrappers.
vi.mock("@/utils/cdf/dms-concurrency", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/dms-concurrency")>();
  return {
    ...actual,
    withDmsRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
    withDmsLeafRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
  };
});

/**
 * REGRESSION: a save deletes the CanvasShape nodes it made obsolete after its upsert. When that
 * delete fails the save has still succeeded (a warning); DMS holds a node and an inline copy of
 * each drawing until a later save deletes the node, and a load shows each drawing once.
 */

const ruled = () => richBlueprint({ shapeRuleGroups: { "draw-plain": ["rg-1"] } });
const unruled = () => richBlueprint({ shapeRuleGroups: {} });
const shapeNodeIds = (fake: FakeDms) =>
  fake
    .nodes("CanvasShape")
    .map((node) => node.externalId.replace(`${BP}_shape_`, ""))
    .sort();

function failNextDelete(fake: FakeDms) {
  const del = fake.client.instances.delete as unknown as {
    mockImplementationOnce: (fn: () => Promise<never>) => void;
  };
  del.mockImplementationOnce(async () => {
    throw Object.assign(new Error("boom"), { status: 500 });
  });
}

describe("a failed delete of obsolete shape nodes", () => {
  it("does not fail the save, and a reload shows every drawing once", async () => {
    const fake = new FakeDms();
    const service = makeService(fake);
    await service.save(ruled(), { userEdit: true });
    expect(shapeNodeIds(fake)).toContain("draw-plain");

    failNextDelete(fake);
    await expect(service.save(unruled(), { userEdit: true })).resolves.toBeDefined();

    expect(shapeNodeIds(fake)).toContain("draw-plain");
    const ids = flatIds((await makeService(fake).load(BP)).definition);
    expect(ids.filter((id, i) => ids.indexOf(id) !== i)).toEqual([]);
  });

  it("is retried by the next save, which then leaves DMS clean", async () => {
    const fake = new FakeDms();
    const service = makeService(fake);
    await service.save(ruled(), { userEdit: true });
    failNextDelete(fake);
    await service.save(unruled(), { userEdit: true });

    await service.save(unruled());

    expect(shapeNodeIds(fake)).not.toContain("draw-plain");
    expect(shapeNodeIds(fake)).not.toContain("draw-linked");
    expect(fake.edges("shape.hasRuleGroup")).toEqual([]);
  });

  it("never deletes a node that a later save wrote again", async () => {
    const fake = new FakeDms();
    const service = makeService(fake);
    await service.save(ruled(), { userEdit: true });
    failNextDelete(fake);
    await service.save(unruled(), { userEdit: true });

    await service.save(ruled(), { userEdit: true });

    expect(shapeNodeIds(fake)).toContain("draw-plain");
    expect(fake.rejected).toEqual([]);
    const ids = flatIds((await makeService(fake).load(BP)).definition);
    expect(ids.filter((id) => id === "draw-plain")).toHaveLength(1);
  });
});
