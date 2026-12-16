import type { BlueprintDefinition } from "@/Blueprint/typings";
import { FakeDms, viewKey } from "@/test-utils/fake-dms";
import { BP, makeService, richBlueprint } from "@/test-utils/save-fixtures";
import { BLUEPRINT_COMMENT_VIEW_V4, BLUEPRINT_SPACE } from "@/utils/cdf/blueprint-views";
import { beforeEach, describe, expect, it, vi } from "vitest";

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
 * REGRESSION: comments keep the sheet and link of a shape the user removed. The removed shapes
 * are the ones missing from the whole saved tree, wherever they were stored: a drawing inline in
 * its sheet wrapper counts, a drawing that only moved between a node and its wrapper does not.
 */

const without = (def: BlueprintDefinition, ...ids: string[]): BlueprintDefinition => {
  type Shapes = NonNullable<BlueprintDefinition["ornateShapes"]>;
  const walk = (shapes: Shapes): Shapes =>
    shapes
      .filter((s) => !ids.includes((s.attrs as { id?: string }).id ?? ""))
      .map((s) => ({ ...s, children: walk((s.children ?? []) as Shapes) }) as Shapes[number]);
  return { ...def, ornateShapes: walk(def.ornateShapes ?? []) };
};

function addComment(fake: FakeDms, id: string, shapeId: string) {
  fake.store.set(`${BLUEPRINT_SPACE}:${id}`, {
    instanceType: "node",
    space: BLUEPRINT_SPACE,
    externalId: id,
    views: {
      [viewKey(BLUEPRINT_COMMENT_VIEW_V4)]: {
        blueprint: { space: BLUEPRINT_SPACE, externalId: BP },
        shape: { space: BLUEPRINT_SPACE, externalId: shapeId },
        text: "hi",
        authorEmail: "a@b.c",
        createdAt: "2026-01-01T00:00:00.000Z",
        resolved: false,
        mentionedEmails: [],
      },
    },
  });
}
const stamps = (fake: FakeDms, id: string) =>
  fake.store.get(`${BLUEPRINT_SPACE}:${id}`)?.views[viewKey(BLUEPRINT_COMMENT_VIEW_V4)];

describe("stamping the comments of removed shapes", () => {
  let fake: FakeDms;
  beforeEach(() => {
    fake = new FakeDms();
    fake.deployedViews.add(viewKey(BLUEPRINT_COMMENT_VIEW_V4));
  });

  it("stamps the sheet of a drawing that was stored inline in its sheet wrapper", async () => {
    const service = makeService(fake);
    const base = richBlueprint({ shapeRuleGroups: {} });
    await service.save(base, { userEdit: true });
    addComment(fake, "c-inline", "draw-plain");

    await service.save(without(base, "draw-plain"), { userEdit: true });

    expect(stamps(fake, "c-inline")?.sheetFile).toBeDefined();
  });

  it("stamps a drawing removed together with a standalone one in the same save", async () => {
    const service = makeService(fake);
    const base = richBlueprint({ shapeRuleGroups: {} });
    await service.save(base, { userEdit: true });
    addComment(fake, "c-inline", "draw-plain");
    addComment(fake, "c-top", "box-plain");

    await service.save(without(base, "draw-plain", "box-plain"), { userEdit: true });

    expect(stamps(fake, "c-inline")?.sheetFile).toBeDefined();
    expect(stamps(fake, "c-top")).not.toHaveProperty("sheetFile");
  });

  it("does not stamp a drawing that only moved from its own node into the wrapper", async () => {
    const service = makeService(fake);
    await service.save(richBlueprint({ shapeRuleGroups: { "draw-plain": ["rg-1"] } }), {
      userEdit: true,
    });
    addComment(fake, "c-moved", "draw-plain");
    fake.resetLogs();

    await service.save(richBlueprint({ shapeRuleGroups: {} }), { userEdit: true });

    expect(stamps(fake, "c-moved")).not.toHaveProperty("sheetFile");
    expect(fake.upsertedItems().some((item) => item.externalId === "c-moved")).toBe(false);
  });
});
