/**
 * Saves that remove, clear or reorder things, and saves around library data and shape config
 * files. Upserts merge, so each of these used to come back (or stay) after the next load.
 */
import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import type { BlueprintDefinition, Rule, RuleGroup, RuleOutput, User } from "@/Blueprint/typings";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { ViewReference } from "@/utils/cdf";
import {
  BLUEPRINT_RULE_BINDING_VIEW,
  BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW,
  BLUEPRINT_RULE_BUNDLE_VIEW,
  BLUEPRINT_RULE_GROUP_CONFIG_VIEW,
  BLUEPRINT_RULE_GROUP_VIEW,
  BLUEPRINT_SPACE,
  CANVAS_SHAPE_VIEW,
  DIGITAL_BLUEPRINT_VIEW,
} from "@/utils/cdf/blueprint-views";
import type { CogniteClient } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";

vi.mock("@/utils/cdf/dms-concurrency", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/dms-concurrency")>();
  return {
    ...actual,
    withDmsRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
    withDmsLeafRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
  };
});

const BP = "bp-rc";

type Item = {
  instanceType: "node" | "edge";
  externalId: string;
  space: string;
  sources?: Array<{ source: { externalId: string }; properties: Record<string, unknown> }>;
};

function setup(role: User["role"] = "editor") {
  const client = createMockCogniteClient({ project: "test-project" });
  vi.mocked(client.instances.query).mockRejectedValue(new Error("no query in unit tests"));
  const service = new BlueprintDMSService(client, {
    email: "test@example.com",
    uid: "test-uid",
    cdfUserExternalId: "test-cdf-user",
    role,
  });
  return { client, service };
}

function resetCalls(client: CogniteClient) {
  vi.mocked(client.instances.upsert).mockClear();
  vi.mocked(client.instances.delete).mockClear();
  vi.mocked(client.files.upload).mockClear();
  vi.mocked(client.files.delete).mockClear();
}

const upserted = (client: CogniteClient) =>
  vi
    .mocked(client.instances.upsert)
    .mock.calls.flatMap(([req]) => (req.items ?? []) as unknown as Item[]);

const upsertedItem = (client: CogniteClient, externalId: string) =>
  upserted(client).find((item) => item.externalId === externalId);

const props = (item: Item | undefined) => item?.sources?.[0]?.properties ?? {};

const deletedIds = (client: CogniteClient) =>
  vi
    .mocked(client.instances.delete)
    .mock.calls.flatMap(([items]) => items as Array<{ externalId: string }>)
    .map((item) => item.externalId);

type Shape = NonNullable<BlueprintDefinition["ornateShapes"]>[number];

const shape = (value: unknown) => value as Shape;

const rect = (id: string) =>
  shape({
    className: "Rect",
    attrs: { id, type: "RECT", x: 0, y: 0, width: 10, height: 10 },
    children: [],
  });

const binding = (property: string, subExtractor?: string) => ({
  space: "cdf_cdm",
  view: "CogniteAsset",
  version: "v1",
  property,
  extractor: "value" as const,
  ...(subExtractor ? { subExtractor } : {}),
});

function blueprint(overrides: Partial<BlueprintDefinition> = {}): BlueprintDefinition {
  return makeBlueprintDefinition({
    externalId: BP,
    ornateShapes: [rect("a")],
    ruleGroups: [
      makeRuleGroup({ id: "g1", rules: [makeRule({ id: "r1" })] }),
      makeRuleGroup({ id: "g2", rules: [makeRule({ id: "r2" })] }),
    ],
    ruleBundles: [],
    shapeRuleGroups: {},
    ...overrides,
  });
}

async function saveTwice(
  service: BlueprintDMSService,
  client: CogniteClient,
  first: BlueprintDefinition,
  second: BlueprintDefinition
) {
  await service.save(first, { userEdit: true });
  resetCalls(client);
  await service.save(second, { userEdit: true });
}

function viewKey(view: ViewReference) {
  return `${view.externalId}/${view.version}`;
}

function cdfNode(externalId: string, view: ViewReference, properties: Record<string, unknown>) {
  return {
    instanceType: "node" as const,
    externalId,
    space: BLUEPRINT_SPACE,
    createdTime: 1,
    lastUpdatedTime: 1,
    properties: { [view.space]: { [viewKey(view)]: properties } },
  };
}

describe("a save deletes and clears what the confirmed state has and the save no longer does", () => {
  it("deletes a removed shape assignment (P1)", async () => {
    const { client, service } = setup();
    const before = blueprint({ shapeRuleGroups: { a: ["g1", "g2"] } });
    await saveTwice(service, client, before, { ...before, shapeRuleGroups: { a: ["g1"] } });
    expect(deletedIds(client)).toContain(`${BP}_shrg_${BP}_shape_a_g2`);
    expect(deletedIds(client)).not.toContain(`${BP}_shrg_${BP}_shape_a_g1`);
  });

  it("deletes a group removed from the blueprint's own bundle (P2)", async () => {
    const { client, service } = setup();
    const before = blueprint({
      ruleBundles: [{ id: "b1", name: "Bundle", ruleGroupIds: ["g1", "g2"] }],
    });
    await saveTwice(service, client, before, {
      ...before,
      ruleBundles: [{ id: "b1", name: "Bundle", ruleGroupIds: ["g1"] }],
    });
    expect(deletedIds(client)).toContain(`${BP}_bndlrg_b1_g2`);
  });

  it("deletes a removed binding (P3)", async () => {
    const { client, service } = setup();
    const withTwo = blueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "g1",
          rules: [makeRule({ id: "r1", propertyBinding: [binding("p"), binding("q")] })],
        }),
      ],
    });
    const withOne = blueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "g1",
          rules: [makeRule({ id: "r1", propertyBinding: [binding("p")] })],
        }),
      ],
    });
    await saveTwice(service, client, withTwo, withOne);
    expect(deletedIds(client)).toContain("r1_bind_1");
    expect(deletedIds(client)).not.toContain("r1_bind_0");
  });

  it("writes a cleared subExtractor, rule metadata and gradient as null (P4)", async () => {
    const { client, service } = setup();
    const rule = (r: Partial<Rule<RuleOutput>>) =>
      blueprint({
        ruleGroups: [makeRuleGroup({ id: "g1", rules: [makeRule({ id: "r1", ...r })] })],
      });
    await saveTwice(
      service,
      client,
      rule({
        type: "gradient",
        gradient: "linear",
        metadata: { source: "import" },
        propertyBinding: [binding("p", "max")],
      }),
      rule({ type: "single", propertyBinding: [binding("p")] })
    );
    expect(props(upsertedItem(client, "r1_bind_0"))).toMatchObject({ subExtractor: null });
    expect(props(upsertedItem(client, "r1"))).toMatchObject({
      metadata: null,
      gradient: null,
      ruleType: "single",
    });
  });

  it("does not delete anything when the blueprint loaded with unreadable bindings", async () => {
    const { client, service } = setup();
    const before = blueprint({ shapeRuleGroups: { a: ["g1", "g2"] } });
    await service.save(before, { userEdit: true });
    (
      service as unknown as { reconcileUnsafeBlueprintIds: Set<string> }
    ).reconcileUnsafeBlueprintIds.add(BP);
    resetCalls(client);
    await service.save({ ...before, shapeRuleGroups: { a: ["g1"] } }, { userEdit: true });
    expect(deletedIds(client)).not.toContain(`${BP}_shrg_${BP}_shape_a_g2`);
  });
});

describe("tags", () => {
  it("are written for every group and cleared as an empty list (RC3)", async () => {
    const { client, service } = setup();
    const tagged = blueprint({
      ruleGroups: [makeRuleGroup({ id: "g1", tags: ["pump"], rules: [makeRule({ id: "r1" })] })],
    });
    await service.save(tagged, { userEdit: true });
    expect(props(upsertedItem(client, "g1"))).toMatchObject({ tags: ["pump"] });
    resetCalls(client);
    await service.save(
      { ...tagged, ruleGroups: [{ ...(tagged.ruleGroups?.[0] as RuleGroup), tags: [] }] },
      { userEdit: true }
    );
    expect(props(upsertedItem(client, "g1")).tags).toEqual([]);
  });

  it("round-trip on the blueprint's own bundles", async () => {
    const { client, service } = setup();
    await service.save(
      blueprint({ ruleBundles: [{ id: "b1", name: "B", ruleGroupIds: ["g1"], tags: ["unit"] }] }),
      { userEdit: true }
    );
    expect(props(upsertedItem(client, "b1"))).toMatchObject({ tags: ["unit"], isGlobal: false });

    vi.mocked(client.instances.list).mockImplementation(async (req) => {
      const text = JSON.stringify(req);
      if (req.instanceType === "edge" && text.includes("blueprint.hasRuleBundle")) {
        return {
          items: [
            {
              instanceType: "edge",
              space: BLUEPRINT_SPACE,
              externalId: "e",
              startNode: { space: BLUEPRINT_SPACE, externalId: BP },
              endNode: { space: BLUEPRINT_SPACE, externalId: "b1" },
            },
          ],
        } as never;
      }
      if (text.includes(BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.externalId)) {
        return {
          items: [
            cdfNode("cfg", BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW, {
              blueprint: { space: BLUEPRINT_SPACE, externalId: BP },
              ruleBundle: { space: BLUEPRINT_SPACE, externalId: "b1" },
              displayOrder: 0,
            }),
          ],
        } as never;
      }
      return { items: [] } as never;
    });
    vi.mocked(client.instances.retrieve).mockImplementation(async (req) => {
      const items = (req.items ?? [])
        .filter((i) => i.externalId === "b1")
        .map(() =>
          cdfNode("b1", BLUEPRINT_RULE_BUNDLE_VIEW, { name: "B", isGlobal: false, tags: ["unit"] })
        );
      return { items } as never;
    });
    const { ruleBundles } = await service.loadRulesPhase(
      { externalId: BP, space: BLUEPRINT_SPACE, name: "x", shapes: [] } as never,
      []
    );
    expect(ruleBundles?.[0]?.tags).toEqual(["unit"]);
  });
});

describe("library data and the blueprint save (RC6)", () => {
  it("never writes a library bundle's node or members, only the blueprint's link to it", async () => {
    const { client, service } = setup();
    await service.save(
      blueprint({
        ruleBundles: [{ id: "lib-b", name: "Lib", ruleGroupIds: ["g1"], isGlobal: true }],
      }),
      { userEdit: true }
    );
    const ids = upserted(client).map((i) => i.externalId);
    expect(ids).not.toContain("lib-b");
    expect(ids.some((id) => id.includes("_bndlrg_lib-b"))).toBe(false);
    expect(ids).toContain(`${BP}_rbdlcfg_lib-b`);
  });

  it("writes every binding field through the library save and removes legacy binding ids (P5, P8)", async () => {
    const { client } = setup("superuser");
    vi.mocked(client.instances.list).mockImplementation(async (req) => {
      if (JSON.stringify(req).includes(BLUEPRINT_RULE_BINDING_VIEW.externalId)) {
        return {
          items: [
            { space: BLUEPRINT_SPACE, externalId: "r1_binding_p" },
            { space: BLUEPRINT_SPACE, externalId: "r1_bind_0" },
          ],
        } as never;
      }
      return { items: [] } as never;
    });
    await BlueprintDMSService.saveGlobalRuleGroup(
      client,
      makeRuleGroup({
        id: "lib-g",
        tags: [],
        rules: [
          makeRule({
            id: "r1",
            type: "gradient",
            gradient: "linear",
            propertyBinding: [binding("p", "max")],
          }),
        ],
      })
    );
    expect(props(upsertedItem(client, "r1_bind_0"))).toMatchObject({
      subExtractor: "max",
      sortOrder: 0,
    });
    expect(props(upsertedItem(client, "r1"))).toMatchObject({ gradient: "linear", priority: 0 });
    expect(props(upsertedItem(client, "lib-g"))).toMatchObject({ tags: [], isGlobal: true });
    expect(deletedIds(client)).toContain("r1_binding_p");
    expect(deletedIds(client)).not.toContain("r1_bind_0");
  });

  it("does not let an editor flip a library group to the blueprint's own", async () => {
    const { client, service } = setup();
    vi.mocked(client.instances.list).mockImplementation(async (req) => {
      const text = JSON.stringify(req);
      if (req.instanceType === "edge" && text.includes("blueprint.hasRuleGroup")) {
        return {
          items: [
            {
              instanceType: "edge",
              space: BLUEPRINT_SPACE,
              externalId: "e",
              startNode: { space: BLUEPRINT_SPACE, externalId: BP },
              endNode: { space: BLUEPRINT_SPACE, externalId: "lib-g" },
            },
          ],
        } as never;
      }
      if (text.includes(BLUEPRINT_RULE_GROUP_CONFIG_VIEW.externalId)) {
        return {
          items: [
            cdfNode("cfg", BLUEPRINT_RULE_GROUP_CONFIG_VIEW, {
              blueprint: { space: BLUEPRINT_SPACE, externalId: BP },
              ruleGroup: { space: BLUEPRINT_SPACE, externalId: "lib-g" },
            }),
          ],
        } as never;
      }
      return { items: [] } as never;
    });
    vi.mocked(client.instances.retrieve).mockImplementation(async (req) => {
      const items = (req.items ?? [])
        .filter((i) => i.externalId === "lib-g")
        .map(() => cdfNode("lib-g", BLUEPRINT_RULE_GROUP_VIEW, { name: "Lib", isGlobal: true }));
      return { items } as never;
    });
    await service.loadRulesPhase(
      { externalId: BP, space: BLUEPRINT_SPACE, name: "x", shapes: [] } as never,
      []
    );
    resetCalls(client);
    vi.mocked(client.instances.list).mockResolvedValue({ items: [] } as never);
    await service.save(
      blueprint({
        ruleGroups: [
          makeRuleGroup({ id: "lib-g", isGlobal: false, rules: [makeRule({ id: "lr" })] }),
        ],
      }),
      { userEdit: true }
    );
    const ids = upserted(client).map((i) => i.externalId);
    expect(ids).not.toContain("lib-g");
    expect(ids).not.toContain("lr");
  });
});

describe("order is position (RC8)", () => {
  it("loads groups by stored order, then id, and renumbers them; bundle members follow", async () => {
    const { client, service } = setup();
    const edgeTo = (type: string, start: string, end: string) => ({
      instanceType: "edge",
      space: BLUEPRINT_SPACE,
      externalId: `${start}-${end}`,
      type: { space: BLUEPRINT_SPACE, externalId: type },
      startNode: { space: BLUEPRINT_SPACE, externalId: start },
      endNode: { space: BLUEPRINT_SPACE, externalId: end },
    });
    vi.mocked(client.instances.list).mockImplementation(async (req) => {
      const text = JSON.stringify(req);
      if (req.instanceType === "edge" && text.includes("blueprint.hasRuleGroup")) {
        return {
          items: [
            edgeTo("blueprint.hasRuleGroup", BP, "g-b"),
            edgeTo("blueprint.hasRuleGroup", BP, "g-a"),
          ],
        } as never;
      }
      if (req.instanceType === "edge" && text.includes("blueprint.hasRuleBundle")) {
        return { items: [edgeTo("blueprint.hasRuleBundle", BP, "b1")] } as never;
      }
      if (req.instanceType === "edge" && text.includes("bundle.hasRuleGroup")) {
        return {
          items: [
            edgeTo("bundle.hasRuleGroup", "b1", "g-b"),
            edgeTo("bundle.hasRuleGroup", "b1", "g-a"),
          ],
        } as never;
      }
      if (text.includes(BLUEPRINT_RULE_GROUP_CONFIG_VIEW.externalId)) {
        return {
          items: ["g-b", "g-a"].map((g) =>
            cdfNode(`cfg-${g}`, BLUEPRINT_RULE_GROUP_CONFIG_VIEW, {
              blueprint: { space: BLUEPRINT_SPACE, externalId: BP },
              ruleGroup: { space: BLUEPRINT_SPACE, externalId: g },
              displayOrder: 3,
            })
          ),
        } as never;
      }
      return { items: [] } as never;
    });
    vi.mocked(client.instances.retrieve).mockImplementation(async (req) => {
      const items = (req.items ?? []).flatMap((i) => {
        if (i.externalId.startsWith("g-")) {
          return [cdfNode(i.externalId, BLUEPRINT_RULE_GROUP_VIEW, { name: i.externalId })];
        }
        if (i.externalId === "b1") {
          return [cdfNode("b1", BLUEPRINT_RULE_BUNDLE_VIEW, { name: "B", isGlobal: false })];
        }
        return [];
      });
      return { items } as never;
    });

    const { ruleGroups, ruleBundles } = await service.loadRulesPhase(
      { externalId: BP, space: BLUEPRINT_SPACE, name: "x", shapes: [] } as never,
      []
    );

    expect(ruleGroups.map((g) => [g.id, g.displayOrder])).toEqual([
      ["g-a", 0],
      ["g-b", 1],
    ]);
    expect(ruleBundles?.[0]?.ruleGroupIds).toEqual(["g-a", "g-b"]);
  });

  it("writes displayOrder and priority as the index, whatever the stored hints say", async () => {
    const { client, service } = setup();
    await service.save(
      blueprint({
        ruleGroups: [
          makeRuleGroup({
            id: "g1",
            displayOrder: 7,
            rules: [makeRule({ id: "r1", priority: 5 }), makeRule({ id: "r2", priority: 5 })],
          }),
          makeRuleGroup({ id: "g2", displayOrder: 7, rules: [makeRule({ id: "r3" })] }),
        ],
      }),
      { userEdit: true }
    );
    expect(props(upsertedItem(client, `${BP}_rgcfg_g1`)).displayOrder).toBe(0);
    expect(props(upsertedItem(client, `${BP}_rgcfg_g2`)).displayOrder).toBe(1);
    expect(props(upsertedItem(client, "r1")).priority).toBe(0);
    expect(props(upsertedItem(client, "r2")).priority).toBe(1);
  });
});

describe("shape config files and user nodes (RC7)", () => {
  const bigText = "x".repeat(41 * 1024);
  const bigShape = (id: string, text = bigText) =>
    shape({
      className: "Text",
      attrs: { id, type: "TEXT", x: 0, y: 0, notes: text },
      children: [],
    });

  it("uploads an oversized config once, and deletes the old file when it changes", async () => {
    const { client, service } = setup();
    await service.save(blueprint({ ornateShapes: [bigShape("t")] }), { userEdit: true });
    expect(client.files.upload).toHaveBeenCalledTimes(1);
    const firstId = (vi.mocked(client.files.upload).mock.calls[0][0] as { externalId: string })
      .externalId;
    expect(firstId.startsWith("bp_shapeconfig_")).toBe(true);

    resetCalls(client);
    await service.save(blueprint({ ornateShapes: [bigShape("t")] }), { userEdit: true });
    expect(client.files.upload).not.toHaveBeenCalled();

    resetCalls(client);
    await service.save(blueprint({ ornateShapes: [bigShape("t", `${bigText}y`)] }), {
      userEdit: true,
    });
    expect(client.files.upload).toHaveBeenCalledTimes(1);
    expect(client.files.delete).toHaveBeenCalledWith([{ externalId: firstId }]);
  });

  it("opening a blueprint uploads nothing and writes no user node", async () => {
    const { client, service } = setup();
    const shapeId = `${BP}_shape_t`;
    const config = { id: "t", className: "Text", attrs: { notes: bigText }, children: [] };
    vi.mocked(client.instances.retrieve).mockImplementation(async (req) => {
      const items = (req.items ?? [])
        .filter((i) => i.externalId === BP)
        .map(() =>
          cdfNode(BP, DIGITAL_BLUEPRINT_VIEW, {
            name: "Doc",
            shapes: [{ space: BLUEPRINT_SPACE, externalId: shapeId }],
            accessRights: [],
          })
        );
      return { items } as never;
    });
    vi.mocked(client.instances.list).mockImplementation(async (req) => {
      if (JSON.stringify(req).includes(CANVAS_SHAPE_VIEW.externalId)) {
        return {
          items: [
            cdfNode(shapeId, CANVAS_SHAPE_VIEW, {
              blueprint: { space: BLUEPRINT_SPACE, externalId: BP },
              shapeType: "TEXT",
              x: 0,
              y: 0,
              shapeConfig: { configFileExternalId: "bp_shapeconfig_old" },
            }),
          ],
        } as never;
      }
      return { items: [] } as never;
    });
    vi.mocked(client.files.getDownloadUrls).mockResolvedValue([
      { externalId: "bp_shapeconfig_old", downloadUrl: "https://files/old" },
    ] as never);
    Object.assign(client, {
      get: vi.fn().mockResolvedValue({ data: JSON.stringify(config) }),
    });

    const { definition } = await service.load(BP);

    expect(definition.ornateShapes).toHaveLength(1);
    expect(client.files.upload).not.toHaveBeenCalled();
    expect(client.instances.upsert).not.toHaveBeenCalled();
  });

  it("a missing config file leaves only its own shape out, and its node alone", async () => {
    const { client, service } = setup();
    const missingId = `${BP}_shape_gone`;
    vi.mocked(client.instances.retrieve).mockImplementation(async (req) => {
      const items = (req.items ?? [])
        .filter((i) => i.externalId === BP)
        .map(() =>
          cdfNode(BP, DIGITAL_BLUEPRINT_VIEW, { name: "Doc", shapes: [], accessRights: [] })
        );
      return { items } as never;
    });
    vi.mocked(client.instances.list).mockImplementation(async (req) => {
      if (JSON.stringify(req).includes(CANVAS_SHAPE_VIEW.externalId)) {
        return {
          items: [
            cdfNode(missingId, CANVAS_SHAPE_VIEW, {
              blueprint: { space: BLUEPRINT_SPACE, externalId: BP },
              shapeType: "TEXT",
              x: 0,
              y: 0,
              shapeConfig: { configFileExternalId: "bp_shapeconfig_gone" },
            }),
            cdfNode(`${BP}_shape_ok`, CANVAS_SHAPE_VIEW, {
              blueprint: { space: BLUEPRINT_SPACE, externalId: BP },
              shapeType: "RECT",
              x: 0,
              y: 0,
              shapeConfig: { id: "ok", className: "Rect", attrs: { id: "ok" }, children: [] },
            }),
          ],
        } as never;
      }
      return { items: [] } as never;
    });
    vi.mocked(client.files.getDownloadUrls).mockRejectedValue(
      Object.assign(new Error("Files not found"), {
        status: 400,
        missing: [{ externalId: "bp_shapeconfig_gone" }],
      })
    );

    const { definition } = await service.load(BP);
    expect(
      definition.ornateShapes?.map((s) => (s as { attrs?: { id?: string } }).attrs?.id)
    ).toEqual(["ok"]);

    resetCalls(client);
    await service.save({ ...definition, name: "Renamed" }, { userEdit: true });
    expect(upsertedItem(client, missingId)).toBeUndefined();
    expect(deletedIds(client)).not.toContain(missingId);
    const root = props(upsertedItem(client, BP));
    expect(root.shapes).toEqual(
      expect.arrayContaining([{ space: BLUEPRINT_SPACE, externalId: missingId }])
    );
  });

  it("an access right whose user could not be read does not block the save (P11)", async () => {
    const { client, service } = setup();
    await service.save(
      blueprint({
        accessRights: [
          { email: "unknown", access: "READ", userExternalId: "someone@example.com" },
          { email: "unknown", access: "READ" },
        ],
      } as Partial<BlueprintDefinition>),
      { userEdit: true }
    );
    const access = upsertedItem(client, `${BP}_access_someone@example.com`);
    expect(props(access).user).toEqual({
      space: BLUEPRINT_SPACE,
      externalId: "someone@example.com",
    });
    expect(upsertedItem(client, "unknown")).toBeUndefined();
  });
});

describe("nested shapes (RC7)", () => {
  const group = shape({
    className: "Group",
    attrs: { id: "grp", type: "GROUP", x: 0, y: 0 },
    children: [rect("child")],
  });

  it("writes a nested child as its own node once a rule group is assigned to it", async () => {
    const { client, service } = setup();
    // The outer group is flattened either way (its child "x" has a group); only the inner one changes.
    const outer = shape({
      className: "Group",
      attrs: { id: "outer", type: "GROUP", x: 0, y: 0 },
      children: [
        rect("x"),
        {
          className: "Group",
          attrs: { id: "inner", type: "GROUP", x: 0, y: 0 },
          children: [rect("leaf")],
        },
      ],
    });
    const before = blueprint({ ornateShapes: [outer], shapeRuleGroups: { x: ["g1"] } });
    await saveTwice(service, client, before, {
      ...before,
      shapeRuleGroups: { x: ["g1"], leaf: ["g1"] },
    });
    expect(upsertedItem(client, `${BP}_shape_leaf`)).toBeDefined();
    expect(upsertedItem(client, `${BP}_shrg_${BP}_shape_leaf_g1`)).toBeDefined();
  });

  it("saves a flattened child's default styles", async () => {
    const { client, service } = setup();
    await service.save(
      blueprint({
        ornateShapes: [group],
        shapeRuleGroups: { child: ["g1"] },
        defaultStyleAttributesByOrnateShapeId: { child: { fill: "#abcdef" } },
      } as Partial<BlueprintDefinition>),
      { userEdit: true }
    );
    expect(props(upsertedItem(client, `${BP}_shape_child`))).toMatchObject({
      defaultFill: "#abcdef",
    });
  });
});

describe("rename", () => {
  it("a description that was the name follows a rename", async () => {
    const { client, service } = setup();
    vi.mocked(client.instances.retrieve).mockImplementation(async (req) => {
      const items = (req.items ?? [])
        .filter((i) => i.externalId === BP)
        .map(() => cdfNode(BP, DIGITAL_BLUEPRINT_VIEW, { name: "Old", description: "Old" }));
      return { items } as never;
    });
    await service.renameBlueprint(BP, "New");
    expect(props(upsertedItem(client, BP))).toMatchObject({ name: "New", description: "New" });

    resetCalls(client);
    // A later save from a page that still holds the old description keeps following.
    await service.save(blueprint({ name: "New", description: "Old" }), { userEdit: true });
    expect(props(upsertedItem(client, BP))).toMatchObject({ description: "New" });
  });
});
