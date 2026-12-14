import type { BlueprintDefinition } from "@/Blueprint/typings";
import { FakeDms, viewKey } from "@/test-utils/fake-dms";
import { BP, flatIds, makeService, richBlueprint } from "@/test-utils/save-fixtures";
import { CANVAS_SHAPE_VIEW } from "@/utils/cdf/blueprint-views";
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
 * REGRESSION: a load gives asset-linked drawings the groups of their blueprint without writing an
 * edge. The save baseline and the flatten decision for a sheet wrapper must come from what DMS
 * holds (explicit edges), or the first edit of a linked drawing duplicated it and a rule-group
 * change failed forever with a missing start node.
 *
 * The data is 1.1.0-shaped: the wrapper keeps its drawings inline and there are no rule edges for
 * them (1.1.0 could not store a rule group on a drawing inside a wrapper at all).
 */

type Shapes = NonNullable<BlueprintDefinition["ornateShapes"]>;

function oneOneZeroBlueprint(): BlueprintDefinition {
  return richBlueprint({ shapeRuleGroups: {} });
}

function moveDrawing(def: BlueprintDefinition, id: string, x: number): BlueprintDefinition {
  const walk = (shapes: Shapes): Shapes =>
    shapes.map((shape) => {
      const children = walk((shape.children ?? []) as Shapes);
      const attrs =
        (shape.attrs as { id?: string }).id === id ? { ...shape.attrs, x } : shape.attrs;
      return { ...shape, attrs, children } as Shapes[number];
    });
  return { ...def, ornateShapes: walk(def.ornateShapes ?? []) };
}

function withSecondGroupOnLinkedDrawing(def: BlueprintDefinition): BlueprintDefinition {
  const [first] = def.ruleGroups ?? [];
  return {
    ...def,
    ruleGroups: [...(def.ruleGroups ?? []), { ...first, id: "rg-2", name: "Second" }],
    shapeRuleGroups: { ...def.shapeRuleGroups, "draw-linked": ["rg-1", "rg-2"] },
  };
}

const shapeNodeIds = (fake: FakeDms) =>
  fake
    .nodes("CanvasShape")
    .map((node) => node.externalId)
    .sort();

describe("saving 1.1.0-shaped data whose drawings inherit rule groups on load", () => {
  let fake: FakeDms;
  beforeEach(async () => {
    fake = new FakeDms();
    await makeService(fake).save(oneOneZeroBlueprint(), { userEdit: true });
    expect(shapeNodeIds(fake).some((id) => id.endsWith("_shape_draw-linked"))).toBe(false);
    expect(fake.edges("shape.hasRuleGroup")).toHaveLength(0);
  });

  it("loads the inherited groups, yet an unchanged save writes and deletes nothing", async () => {
    const service = makeService(fake);
    const { definition } = await service.load(BP);
    expect(definition.shapeRuleGroups?.["draw-linked"]).toEqual(["rg-1"]);

    fake.resetLogs();
    await service.save(definition);

    expect(fake.upsertedBlueprintItems()).toEqual([]);
    expect(fake.deletes).toEqual([]);
  });

  it("moving a linked drawing after load leaves one copy of it, also after a reload", async () => {
    const service = makeService(fake);
    const { definition } = await service.load(BP);

    fake.resetLogs();
    await service.save(moveDrawing(definition, "draw-linked", 555), { userEdit: true });

    // The groups were inherited, not assigned: the drawing stays inline and gets no node.
    expect(shapeNodeIds(fake).some((id) => id.endsWith("_shape_draw-linked"))).toBe(false);
    expect(fake.edges("shape.hasRuleGroup")).toHaveLength(0);
    const reloaded = await makeService(fake).load(BP);
    expect(flatIds(reloaded.definition).filter((id) => id === "draw-linked")).toHaveLength(1);
    expect(fake.rejected).toEqual([]);
  });

  it("changing the groups of a linked drawing after load is saved, not refused with a missing start node", async () => {
    const service = makeService(fake);
    const { definition } = await service.load(BP);

    fake.resetLogs();
    await service.save(withSecondGroupOnLinkedDrawing(definition), { userEdit: true });
    expect(fake.rejected).toEqual([]);

    const reloaded = await makeService(fake).load(BP);
    expect(shapeNodeIds(fake)).toContain(`${BP}_shape_draw-linked`);
    expect(reloaded.definition.shapeRuleGroups?.["draw-linked"]).toEqual(["rg-1", "rg-2"]);
    const ids = flatIds(reloaded.definition);
    expect(new Set(ids).size).toBe(ids.length);
  });

  it("an assignment the user made is kept by later saves of the same session", async () => {
    const service = makeService(fake);
    const { definition } = await service.load(BP);
    const assigned = withSecondGroupOnLinkedDrawing(definition);
    await service.save(assigned, { userEdit: true });

    fake.resetLogs();
    await service.save(moveDrawing(assigned, "draw-linked", 321), { userEdit: true });

    expect(fake.rejected).toEqual([]);
    expect(fake.edges("shape.hasRuleGroup").length).toBeGreaterThan(0);
    const ids = flatIds((await makeService(fake).load(BP)).definition);
    expect(ids.filter((id) => id === "draw-linked")).toHaveLength(1);
  });
});

describe("loading a drawing that exists twice", () => {
  it("shows one copy, the standalone node's, when its wrapper still holds an inline one", async () => {
    const fake = new FakeDms();
    await makeService(fake).save(richBlueprint({ shapeRuleGroups: { "draw-plain": ["rg-1"] } }), {
      userEdit: true,
    });
    // The wrapper is flattened: every child has its own node. Put an old inline copy back.
    const wrapper = fake.store.get(`sp_blueprint_datamodel:${BP}_shape_drawings-sheet-1`);
    const config = wrapper?.views[viewKey(CANVAS_SHAPE_VIEW)]?.shapeConfig as
      | { children?: unknown[] }
      | undefined;
    if (!config) throw new Error("wrapper node has no shapeConfig");
    config.children = [
      {
        className: "Rect",
        attrs: { id: "draw-plain", type: "RECT", x: 1, y: 1, width: 5, height: 5 },
        children: [],
      },
    ];

    const loaded = await makeService(fake).load(BP);

    expect(flatIds(loaded.definition).filter((id) => id === "draw-plain")).toHaveLength(1);
    const wrapperShape = (loaded.definition.ornateShapes ?? []).find(
      (s) => (s.attrs as { id?: string }).id === "drawings-sheet-1"
    );
    const drawn = (wrapperShape?.children ?? []).find(
      (s) => (s.attrs as { id?: string }).id === "draw-plain"
    );
    expect((drawn?.attrs as { x?: number }).x).toBe(200);
  });
});
