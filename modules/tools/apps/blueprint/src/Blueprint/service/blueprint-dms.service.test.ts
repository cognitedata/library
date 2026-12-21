import { getBlueprintUserExternalId } from "@/Blueprint/service/blueprint-dms-helpers";
import BlueprintDMSService, {
  type BlueprintSaveOptions,
} from "@/Blueprint/service/blueprint-dms.service";
import { BlueprintSaveSkippedError } from "@/Blueprint/service/cdf-error-utils";
import type { BlueprintDefinition, RuleGroup, User } from "@/Blueprint/typings";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { ViewReference } from "@/utils/cdf";
import type { DirectRelation } from "@/utils/cdf/blueprint-types";
import {
  BLUEPRINT_COMMENT_VIEW_V4,
  BLUEPRINT_HAS_RULE_BUNDLE_EDGE,
  BLUEPRINT_HAS_RULE_GROUP_EDGE,
  BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW,
  BLUEPRINT_RULE_BUNDLE_VIEW,
  BLUEPRINT_RULE_GROUP_CONFIG_VIEW,
  BLUEPRINT_RULE_GROUP_VIEW,
  BLUEPRINT_RULE_VIEW,
  BLUEPRINT_SPACE,
  BUNDLE_HAS_RULE_GROUP_EDGE,
  CANVAS_SHAPE_VIEW,
  DIGITAL_BLUEPRINT_VIEW,
  SHAPE_HAS_RULE_GROUP_EDGE,
} from "@/utils/cdf/blueprint-views";
import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";

// Concurrency utility is a static import; stubbed to execute retry wrappers immediately in tests.
vi.mock("@/utils/cdf/dms-concurrency", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/dms-concurrency")>();
  return {
    ...actual,
    withDmsRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
    withDmsLeafRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
  };
});

type InstancesUpsertItem = NonNullable<
  Parameters<CogniteClient["instances"]["upsert"]>[0]["items"]
>[number];

type DirtyFilterHarness = {
  filterDirtyUpsertItems: (
    allItems: InstancesUpsertItem[],
    blueprintExternalId: string,
    options?: BlueprintSaveOptions
  ) => { itemsToUpsert: InstancesUpsertItem[]; changedCount: number };
  lastSavedItemMap: Map<string, Map<string, string>>;
  buildUpsertSnapshotMap: (items: InstancesUpsertItem[]) => Map<string, string>;
};

function createDirtyFilterHarness(): DirtyFilterHarness {
  const client = createMockCogniteClient({ project: "test-project" });
  return new BlueprintDMSService(client, {
    email: "test@example.com",
    role: "editor",
  }) as unknown as DirtyFilterHarness;
}

function nodeItem(externalId: string, props: Record<string, unknown> = {}): InstancesUpsertItem {
  return {
    instanceType: "node",
    externalId,
    space: BLUEPRINT_SPACE,
    sources: [
      {
        source: {
          type: "view",
          space: BLUEPRINT_SPACE,
          externalId: "CanvasShape",
          version: "v1",
        },
        properties: props,
      },
    ],
  } as InstancesUpsertItem;
}

function viewPropertyKey(view: ViewReference): string {
  return `${view.externalId}/${view.version}`;
}

function cdfNode(externalId: string, view: ViewReference, properties: Record<string, unknown>) {
  return {
    instanceType: "node" as const,
    externalId,
    space: BLUEPRINT_SPACE,
    createdTime: 1_700_000_000_000,
    lastUpdatedTime: 1_700_000_000_000,
    properties: {
      [view.space]: {
        [viewPropertyKey(view)]: properties,
      },
    },
  };
}

type DigitalBlueprintNodeOptions = {
  name?: string;
  visibility?: "PUBLIC" | "PRIVATE" | "PROTECTED";
  createdBy?: { externalId: string };
  lastOpened?: string;
  shapes?: Array<{ space: string; externalId: string }>;
  accessRights?: Array<{ space: string; externalId: string }>;
  smartTags?: Array<{ space: string; externalId: string }>;
  backgroundFiles?: Array<{ space: string; externalId: string }>;
};

function digitalBlueprintNode(
  blueprintId: string,
  name = "Bridge Drawing",
  options: DigitalBlueprintNodeOptions = {}
) {
  return cdfNode(blueprintId, DIGITAL_BLUEPRINT_VIEW, {
    name: options.name ?? name,
    lastOpened: options.lastOpened ?? "2025-06-01T00:00:00.000Z",
    shapes: options.shapes ?? [],
    smartTags: options.smartTags ?? [],
    backgroundFiles: options.backgroundFiles ?? [],
    accessRights: options.accessRights ?? [],
    ...(options.visibility ? { visibility: options.visibility } : {}),
    ...(options.createdBy
      ? { createdBy: { space: BLUEPRINT_SPACE, externalId: options.createdBy.externalId } }
      : {}),
  });
}

function deletedBlueprintNode(id: string, name: string, options: DigitalBlueprintNodeOptions = {}) {
  const node = digitalBlueprintNode(id, name, {
    ...options,
    createdBy: { externalId: "test-cdf-user" },
  });
  Object.assign(
    node.properties[BLUEPRINT_SPACE][
      `${DIGITAL_BLUEPRINT_VIEW.externalId}/${DIGITAL_BLUEPRINT_VIEW.version}`
    ],
    { isArchived: true }
  );
  return node;
}

function ruleGroupNode(
  groupId: string,
  name = "Pressure limits",
  extra: Record<string, unknown> = {}
) {
  return cdfNode(groupId, BLUEPRINT_RULE_GROUP_VIEW, { name, ...extra });
}

function ruleNode(ruleId: string, ruleGroupId: string) {
  return cdfNode(ruleId, BLUEPRINT_RULE_VIEW, {
    expression: "true",
    output: { fill: "#ff0000" },
    ruleGroup: { space: BLUEPRINT_SPACE, externalId: ruleGroupId },
    priority: 1,
  });
}

function ornateRect(id: string) {
  return {
    className: "Rect",
    attrs: { id, x: 10, y: 20, width: 100, height: 50 },
    children: [],
  };
}

function ruleGroupConfigNode(configId: string, blueprintId: string, ruleGroupId: string) {
  return cdfNode(configId, BLUEPRINT_RULE_GROUP_CONFIG_VIEW, {
    blueprint: { space: BLUEPRINT_SPACE, externalId: blueprintId },
    ruleGroup: { space: BLUEPRINT_SPACE, externalId: ruleGroupId },
    enabled: true,
    displayOrder: 1,
  });
}

function blueprintHasRuleGroupEdge(edgeId: string, blueprintId: string, ruleGroupId: string) {
  return {
    instanceType: "edge" as const,
    externalId: edgeId,
    space: BLUEPRINT_SPACE,
    startNode: { space: BLUEPRINT_SPACE, externalId: blueprintId },
    endNode: { space: BLUEPRINT_SPACE, externalId: ruleGroupId },
    type: BLUEPRINT_HAS_RULE_GROUP_EDGE,
  };
}

type DmsListFixture = {
  blueprintHasRuleGroupEdges?: unknown[];
  blueprintHasRuleBundleEdges?: unknown[];
  blueprintHasRuleSetEdges?: unknown[];
  bundleHasRuleGroupEdges?: unknown[];
  shapeHasRuleGroupEdges?: unknown[];
  canvasShapes?: unknown[];
  rulesForGroups?: unknown[];
  ruleGroupConfigs?: unknown[];
  ruleBundleConfigs?: unknown[];
  digitalBlueprints?: unknown[];
  blueprintComments?: unknown[];
  canvasShapeRefsByBlueprint?: Record<string, Array<{ space: string; externalId: string }>>;
  globalRuleGroups?: unknown[];
  globalRuleBundles?: unknown[];
};

function listViewExternalId(req: { sources?: Array<{ source?: { externalId?: string } }> }) {
  return req.sources?.[0]?.source?.externalId;
}

function isBlueprintHasRuleGroupEdgeList(req: {
  instanceType?: string;
  filter?: unknown;
}): boolean {
  if (req.instanceType !== "edge") return false;
  const filterText = JSON.stringify(req.filter ?? {});
  return filterText.includes(BLUEPRINT_HAS_RULE_GROUP_EDGE.externalId);
}

function isBlueprintHasRuleBundleEdgeList(req: {
  instanceType?: string;
  filter?: unknown;
}): boolean {
  if (req.instanceType !== "edge") return false;
  const filterText = JSON.stringify(req.filter ?? {});
  return filterText.includes(BLUEPRINT_HAS_RULE_BUNDLE_EDGE.externalId);
}

function isBundleHasRuleGroupEdgeList(req: { instanceType?: string; filter?: unknown }): boolean {
  if (req.instanceType !== "edge") return false;
  const filterText = JSON.stringify(req.filter ?? {});
  return filterText.includes(BUNDLE_HAS_RULE_GROUP_EDGE.externalId);
}

function isShapeHasRuleGroupEdgeList(req: { instanceType?: string; filter?: unknown }): boolean {
  if (req.instanceType !== "edge") return false;
  const filterText = JSON.stringify(req.filter ?? {});
  return filterText.includes(SHAPE_HAS_RULE_GROUP_EDGE.externalId);
}

function filterBundleHasRuleGroupEdges(edges: unknown[], req: { filter?: unknown }): unknown[] {
  const filterText = JSON.stringify(req.filter ?? {});
  if (!filterText.includes('"startNode"')) return edges;
  return edges.filter((edge) => {
    const startId = (edge as { startNode?: { externalId?: string } }).startNode?.externalId;
    return startId != null && filterText.includes(startId);
  });
}

function installDmsListMock(client: CogniteClient, fixture: DmsListFixture = {}) {
  vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
    if (isBlueprintHasRuleGroupEdgeList(req)) {
      return { items: fixture.blueprintHasRuleGroupEdges ?? [] } as never;
    }
    if (isBlueprintHasRuleBundleEdgeList(req)) {
      return { items: fixture.blueprintHasRuleBundleEdges ?? [] } as never;
    }
    if (isBundleHasRuleGroupEdgeList(req)) {
      return {
        items: filterBundleHasRuleGroupEdges(fixture.bundleHasRuleGroupEdges ?? [], req),
      } as never;
    }
    if (isShapeHasRuleGroupEdgeList(req)) {
      return { items: fixture.shapeHasRuleGroupEdges ?? [] } as never;
    }
    if (req.instanceType === "node") {
      const viewId = listViewExternalId(req);
      if (viewId === DIGITAL_BLUEPRINT_VIEW.externalId) {
        return { items: fixture.digitalBlueprints ?? [] } as never;
      }
      if (viewId === BLUEPRINT_COMMENT_VIEW_V4.externalId) {
        return { items: fixture.blueprintComments ?? [] } as never;
      }
      if (viewId === CANVAS_SHAPE_VIEW.externalId) {
        const filterText = JSON.stringify(req.filter ?? {});
        for (const [blueprintId, refs] of Object.entries(
          fixture.canvasShapeRefsByBlueprint ?? {}
        )) {
          if (filterText.includes(blueprintId)) {
            return { items: refs } as never;
          }
        }
        return { items: fixture.canvasShapes ?? [] } as never;
      }
      if (viewId === BLUEPRINT_RULE_VIEW.externalId) {
        return { items: fixture.rulesForGroups ?? [] } as never;
      }
      if (viewId === BLUEPRINT_RULE_GROUP_CONFIG_VIEW.externalId) {
        return { items: fixture.ruleGroupConfigs ?? [] } as never;
      }
      if (viewId === BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.externalId) {
        return { items: fixture.ruleBundleConfigs ?? [] } as never;
      }
      if (viewId === BLUEPRINT_RULE_GROUP_VIEW.externalId) {
        return { items: fixture.globalRuleGroups ?? [] } as never;
      }
      if (viewId === BLUEPRINT_RULE_BUNDLE_VIEW.externalId) {
        return { items: fixture.globalRuleBundles ?? [] } as never;
      }
    }
    return { items: [] } as never;
  });
}

function installRetrieveRouter(
  client: CogniteClient,
  nodesByExternalId: Record<string, ReturnType<typeof cdfNode>>
) {
  vi.spyOn(client.instances, "retrieve").mockImplementation(async (req) => {
    const items = (req.items ?? [])
      .map((item) => nodesByExternalId[item.externalId])
      .filter(Boolean);
    return { items } as never;
  });
}

function setupPassiveDmsMocks(client: CogniteClient) {
  vi.spyOn(client.instances, "query").mockImplementation(async (req) => {
    const shapesQuery = (req as { with?: { shapes?: { nodes?: { filter?: unknown } } } }).with
      ?.shapes;
    if (shapesQuery) {
      const res = await client.instances.list({
        instanceType: "node",
        sources: [{ source: { type: "view", ...CANVAS_SHAPE_VIEW } }],
        filter: shapesQuery.nodes?.filter as never,
        limit: 1000,
      });
      return { items: { shapes: res.items ?? [] } } as never;
    }
    throw new Error("DMS query unavailable in unit test");
  });
  vi.spyOn(client.instances, "delete").mockResolvedValue({} as never);
  vi.spyOn(client.instances, "upsert").mockResolvedValue({ items: [] } as never);
}

function createDmsService(
  client: CogniteClient,
  user: Partial<User> & Pick<User, "role"> = { role: "editor" }
) {
  return new BlueprintDMSService(client, {
    email: "test@example.com",
    uid: "test-user-uid",
    cdfUserExternalId: "test-cdf-user",
    ...user,
  });
}

describe("BlueprintDMSService.save (critical path)", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("upserts the DigitalBlueprint node on save", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);

    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: "bp-save-1",
      name: "Save test",
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    const reference = await service.save(blueprint, { forceFullSave: true });

    expect(upsert).toHaveBeenCalled();
    const upsertedItems = upsert.mock.calls.flatMap((call) => call[0]?.items ?? []);
    expect(
      upsertedItems.some((item) => item.instanceType === "node" && item.externalId === "bp-save-1")
    ).toBe(true);
    expect(reference).toMatchObject({
      externalId: "bp-save-1",
      name: "Save test",
    });
  });

  it("rejects save when user identity cannot be resolved", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);

    const service = createDmsService(client, {
      role: "editor",
      email: undefined,
      uid: undefined,
      cdfUserExternalId: undefined,
    });
    const blueprint = makeBlueprintDefinition({
      externalId: "bp-unresolved-user",
      name: "Should not save",
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
      createdBy: { role: "editor" },
    });

    await expect(service.save(blueprint, { forceFullSave: true })).rejects.toThrow(
      "ensureUserNode: Cannot save blueprint without a resolvable user identity"
    );
  });

  it("writes createdBy as the current user when the blueprint does not exist yet (creation)", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);
    installRetrieveRouter(client, {}); // node does not exist yet — nothing to find

    const upsert = vi.spyOn(client.instances, "upsert");
    const user: User = {
      email: "creator@example.com",
      role: "editor",
      uid: "creator-uid",
      cdfUserExternalId: "creator@example.com",
    };
    const service = createDmsService(client, user);
    // createdBy is missing/unresolvable on the incoming definition (e.g. a brand-new
    // "Untitled Blueprint") — the current user must be declared owner immediately.
    const blueprint = makeBlueprintDefinition({
      externalId: "bp-new-owner",
      name: "New blueprint",
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
      createdBy: { role: "editor" },
    });

    await service.save(blueprint, { forceFullSave: true });

    const upsertedItems = upsert.mock.calls.flatMap((call) => call[0]?.items ?? []);
    const mainNode = upsertedItems.find(
      (item) => item.instanceType === "node" && item.externalId === "bp-new-owner"
    ) as { sources?: Array<{ properties?: Record<string, unknown> }> } | undefined;
    const properties = mainNode?.sources?.[0]?.properties ?? {};
    expect(properties.createdBy).toEqual({
      space: BLUEPRINT_SPACE,
      externalId: getBlueprintUserExternalId(user),
    });
  });

  it("never rewrites createdBy on a save of an already-existing blueprint (owner preserved)", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);
    installRetrieveRouter(client, {
      "bp-existing-owner": digitalBlueprintNode("bp-existing-owner", "Existing blueprint", {
        createdBy: { externalId: "original-owner@example.com" },
      }),
    });

    const upsert = vi.spyOn(client.instances, "upsert");
    // The saving user is NOT the original owner — if createdBy were rewritten, ownership
    // would incorrectly transfer to them.
    const service = createDmsService(client, {
      email: "editor@example.com",
      role: "editor",
      uid: "editor-uid",
      cdfUserExternalId: "editor@example.com",
    });
    const blueprint = makeBlueprintDefinition({
      externalId: "bp-existing-owner",
      name: "Existing blueprint",
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
      createdBy: { email: "original-owner@example.com", role: "editor" },
    });

    await service.save(blueprint, { forceFullSave: true });

    const upsertedItems = upsert.mock.calls.flatMap((call) => call[0]?.items ?? []);
    const mainNode = upsertedItems.find(
      (item) => item.instanceType === "node" && item.externalId === "bp-existing-owner"
    ) as { sources?: Array<{ properties?: Record<string, unknown> }> } | undefined;
    const properties = mainNode?.sources?.[0]?.properties ?? {};
    // createdBy is omitted entirely — `replace: false` merge semantics mean DMS keeps
    // whatever owner was persisted at creation, forever.
    expect(properties).not.toHaveProperty("createdBy");
    // updatedBy still reflects whoever is saving right now.
    expect(properties.updatedBy).toBeDefined();
  });

  it("does not throw when blueprint.createdBy is unknown — it saves under the current user", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);
    installRetrieveRouter(client, {}); // node does not exist yet

    const service = createDmsService(client, {
      email: "current-user@example.com",
      role: "editor",
      uid: "current-user-uid",
      cdfUserExternalId: "current-user@example.com",
    });
    const blueprint = makeBlueprintDefinition({
      externalId: "bp-unknown-createdby",
      name: "Unknown owner blueprint",
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
      createdBy: { email: "unknown", role: "viewer" },
    });

    await expect(service.save(blueprint, { forceFullSave: true })).resolves.toMatchObject({
      externalId: "bp-unknown-createdby",
    });
  });
});

describe("BlueprintDMSService.loadRulesPhase", () => {
  const blueprintId = "bp-rules-phase";
  const ruleGroupId = "rg-test";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  describe("a rule read that failed while the blueprint opened", () => {
    const blueprintProps = {
      externalId: blueprintId,
      space: BLUEPRINT_SPACE,
      name: "Rules Phase BP",
      lastOpened: "2025-06-01T00:00:00.000Z",
      shapes: [],
    };

    it("refuses to save, because the empty result could unlink the groups DMS still holds", async () => {
      const client = createMockCogniteClient({ project: "test-project" });
      setupPassiveDmsMocks(client);
      installDmsListMock(client, {
        blueprintHasRuleGroupEdges: [
          blueprintHasRuleGroupEdge("edge-bp-rg", blueprintId, ruleGroupId),
        ],
      });
      const okList = vi.mocked(client.instances.list).getMockImplementation()!;
      vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
        const isGroupEdgeList =
          (req as { instanceType?: string }).instanceType === "edge" &&
          JSON.stringify(req).includes("hasRuleGroup") &&
          !JSON.stringify(req).includes("shape");
        if (isGroupEdgeList) {
          throw Object.assign(new Error("Too many requests"), { status: 429 });
        }
        return okList(req as never);
      });
      const service = createDmsService(client);

      await service.loadRulesPhase(blueprintProps, []);

      expect(service.isRuleLoadComplete(blueprintId)).toBe(false);
      await expect(
        service.save(
          makeBlueprintDefinition({
            externalId: blueprintId,
            ruleGroups: [],
            ruleBundles: [],
            shapeRuleGroups: {},
            ornateShapes: [ornateRect("rect-1")],
          }),
          { forceFullSave: true }
        )
      ).rejects.toBeInstanceOf(BlueprintSaveSkippedError);
    });
  });

  describe("saving rule groups without rules after the load", () => {
    const blueprintProps = {
      externalId: blueprintId,
      space: BLUEPRINT_SPACE,
      name: "Rules Phase BP",
      lastOpened: "2025-06-01T00:00:00.000Z",
      shapes: [],
    };
    const emptiedBlueprint = () =>
      makeBlueprintDefinition({
        externalId: blueprintId,
        ruleGroups: [makeRuleGroup({ id: ruleGroupId, rules: [] })],
        shapeRuleGroups: { "rect-1": [ruleGroupId] },
        ornateShapes: [ornateRect("rect-1")],
      });
    const loadWith = async (rules: ReturnType<typeof ruleNode>[]) => {
      const client = createMockCogniteClient({ project: "test-project" });
      setupPassiveDmsMocks(client);
      installDmsListMock(client, {
        blueprintHasRuleGroupEdges: [
          blueprintHasRuleGroupEdge("edge-bp-rg", blueprintId, ruleGroupId),
        ],
        rulesForGroups: rules,
        ruleGroupConfigs: [ruleGroupConfigNode("cfg-1", blueprintId, ruleGroupId)],
      });
      installRetrieveRouter(client, {
        [ruleGroupId]: ruleGroupNode(ruleGroupId, "Test Group"),
      });
      const service = createDmsService(client);
      await service.loadRulesPhase(blueprintProps, []);
      return service;
    };

    it("saves once the user deleted the last rule of a fully loaded blueprint", async () => {
      const service = await loadWith([ruleNode("rule-1", ruleGroupId)]);
      expect(service.isRuleLoadComplete(blueprintId)).toBe(true);
      await expect(
        service.save(emptiedBlueprint(), { forceFullSave: true })
      ).resolves.toBeDefined();
    });

    it("saves an empty group whose rule list was read and is empty", async () => {
      const service = await loadWith([]);
      expect(service.isRuleLoadComplete(blueprintId)).toBe(true);
      await expect(
        service.save(emptiedBlueprint(), { forceFullSave: true })
      ).resolves.toBeDefined();
    });

    it("still skips the save when a group's rules could not be read", async () => {
      const client = createMockCogniteClient({ project: "test-project" });
      setupPassiveDmsMocks(client);
      installDmsListMock(client, {
        blueprintHasRuleGroupEdges: [
          blueprintHasRuleGroupEdge("edge-bp-rg", blueprintId, ruleGroupId),
        ],
        rulesForGroups: [],
        ruleGroupConfigs: [ruleGroupConfigNode("cfg-1", blueprintId, ruleGroupId)],
      });
      const listMock = vi.mocked(client.instances.list);
      const baseList = listMock.getMockImplementation();
      listMock.mockImplementation((req) => {
        const sources = req.sources;
        if (
          sources?.some(
            (s) =>
              "source" in s &&
              s.source &&
              "externalId" in s.source &&
              s.source.externalId === "BlueprintRule"
          )
        ) {
          return Promise.reject(new Error("DMS rule list failed"));
        }
        return baseList ? baseList(req) : Promise.resolve({ items: [] });
      });
      installRetrieveRouter(client, {
        [ruleGroupId]: ruleGroupNode(ruleGroupId, "Test Group"),
      });
      const service = createDmsService(client);
      await service.loadRulesPhase(blueprintProps, []);
      expect(service.isRuleLoadComplete(blueprintId)).toBe(false);
      await expect(
        service.save(emptiedBlueprint(), { forceFullSave: true })
      ).rejects.toBeInstanceOf(BlueprintSaveSkippedError);
    });
  });
});

describe("BlueprintDMSService.delete", () => {
  const blueprintId = "bp-delete-1";
  const shapeId = `${blueprintId}_shape_rect-1`;

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("refuses to delete schema node external ids", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    const service = createDmsService(client);

    await expect(service.delete(BLUEPRINT_HAS_RULE_GROUP_EDGE.externalId)).rejects.toThrow(
      /Refusing to delete blueprint schema node/
    );
  });

  it("throws when blueprint node is not returned from DMS", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installRetrieveRouter(client, {});

    const service = createDmsService(client);
    await expect(service.delete("missing-blueprint")).rejects.toThrow(
      /Cannot delete blueprint: DigitalBlueprint instance was not returned/
    );
  });

  it("deletes blueprint node and related child nodes", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      canvasShapeRefsByBlueprint: {
        [blueprintId]: [{ space: BLUEPRINT_SPACE, externalId: shapeId }],
      },
    });
    installRetrieveRouter(client, {
      [blueprintId]: deletedBlueprintNode(blueprintId, "Delete Me", {
        shapes: [{ space: BLUEPRINT_SPACE, externalId: shapeId }],
        accessRights: [{ space: BLUEPRINT_SPACE, externalId: "ar-1" }],
        smartTags: [{ space: BLUEPRINT_SPACE, externalId: "tag-1" }],
        backgroundFiles: [{ space: BLUEPRINT_SPACE, externalId: "bg-1" }],
      }),
    });

    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);
    await service.delete(blueprintId);

    const deletedNodes = deleteSpy.mock.calls.flatMap((call) => call[0] ?? []);
    const deletedExternalIds = deletedNodes
      .filter((item) => item && typeof item === "object" && "externalId" in item)
      .map((item) => String((item as { externalId: string }).externalId));

    expect(deletedExternalIds).toEqual(
      expect.arrayContaining([blueprintId, shapeId, "ar-1", "tag-1", "bg-1"])
    );
  });

  it("leaves a rule group alone when its global flag could not be read", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      canvasShapeRefsByBlueprint: { [blueprintId]: [] },
      blueprintHasRuleGroupEdges: [
        blueprintHasRuleGroupEdge("edge-del", blueprintId, "rg-library"),
      ],
    });
    // The group node is not returned, as when its read failed or was cut short.
    installRetrieveRouter(client, {
      [blueprintId]: deletedBlueprintNode(blueprintId, "Delete Me", { shapes: [] }),
    });

    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);
    await service.delete(blueprintId);

    const deletedExternalIds = deleteSpy.mock.calls
      .flatMap((call) => call[0] ?? [])
      .map((item) => String((item as { externalId: string }).externalId));
    expect(deletedExternalIds).toContain(blueprintId);
    expect(deletedExternalIds).not.toContain("rg-library");
  });

  it("deletes a rule group that is confirmed as not global", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      canvasShapeRefsByBlueprint: { [blueprintId]: [] },
      blueprintHasRuleGroupEdges: [blueprintHasRuleGroupEdge("edge-del", blueprintId, "rg-local")],
    });
    installRetrieveRouter(client, {
      [blueprintId]: deletedBlueprintNode(blueprintId, "Delete Me", { shapes: [] }),
      "rg-local": ruleGroupNode("rg-local", "Local group", { isGlobal: false }),
    });

    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);
    await service.delete(blueprintId);

    const deletedExternalIds = deleteSpy.mock.calls
      .flatMap((call) => call[0] ?? [])
      .map((item) => String((item as { externalId: string }).externalId));
    expect(deletedExternalIds).toContain("rg-local");
  });
});

describe("BlueprintDMSService.save (rule bundles, shape assignments, access)", () => {
  const blueprintId = "bp-save-rich";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("deletes removed canvas shapes on a subsequent save", async () => {
    const shape1 = `${blueprintId}_shape_rect-1`;
    const shape2 = `${blueprintId}_shape_rect-2`;
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      canvasShapeRefsByBlueprint: {
        [blueprintId]: [
          { space: BLUEPRINT_SPACE, externalId: shape1 },
          { space: BLUEPRINT_SPACE, externalId: shape2 },
        ],
      },
    });

    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);
    const initial = makeBlueprintDefinition({
      externalId: blueprintId,
      ornateShapes: [ornateRect("rect-1"), ornateRect("rect-2")],
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    await service.save(initial, { forceFullSave: true });

    const trimmed = makeBlueprintDefinition({
      externalId: blueprintId,
      ornateShapes: [ornateRect("rect-1")],
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
    });
    await service.save(trimmed, { forceFullSave: true });

    const deletedIds = deleteSpy.mock.calls
      .flatMap((call) => call[0] ?? [])
      .map((item) => (item as { externalId: string }).externalId);
    expect(deletedIds).toContain(shape2);
  });

  it("unlinks several removed rule groups in batched requests, only for this blueprint's shapes", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleGroupEdges: [
        blueprintHasRuleGroupEdge("edge-a", blueprintId, "rg-a"),
        blueprintHasRuleGroupEdge("edge-b", blueprintId, "rg-b"),
      ],
      ruleGroupConfigs: [
        ruleGroupConfigNode("cfg-a", blueprintId, "rg-a"),
        ruleGroupConfigNode("cfg-b", blueprintId, "rg-b"),
      ],
      shapeHasRuleGroupEdges: [
        { space: BLUEPRINT_SPACE, externalId: "shape-edge-a", instanceType: "edge" },
      ],
    });
    const listSpy = vi.mocked(client.instances.list);
    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);

    await service.save(
      makeBlueprintDefinition({
        externalId: blueprintId,
        ornateShapes: [ornateRect("rect-1")],
        ruleGroups: [],
        ruleBundles: [],
        shapeRuleGroups: {},
      }),
      { forceFullSave: true }
    );

    const unlinkLists = listSpy.mock.calls
      .map(([req]) => JSON.stringify(req))
      .filter((r) => r.includes('"in"') && (r.includes("rg-a") || r.includes("rg-b")));
    // One configs list and one edge list, each covering both groups.
    expect(unlinkLists).toHaveLength(2);
    expect(unlinkLists.every((r) => r.includes("rg-a") && r.includes("rg-b"))).toBe(true);
    expect(unlinkLists.some((r) => r.includes(`${blueprintId}_shape_rect-1`))).toBe(true);
    const deletedIds = deleteSpy.mock.calls
      .flatMap((call) => call[0] ?? [])
      .map((item) => (item as { externalId: string }).externalId);
    expect(deletedIds).toEqual(expect.arrayContaining(["cfg-a", "cfg-b", "shape-edge-a"]));
    vi.restoreAllMocks();
  });

  it("does not write a just-imported library group back on the next save", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);
    const libraryGroup = makeRuleGroup({
      id: "lib-group-1",
      isGlobal: true,
      rules: [makeRule({ id: "lib-rule-1" })],
    });
    vi.spyOn(BlueprintDMSService, "fetchGlobalRuleGroupFull").mockResolvedValue(libraryGroup);
    const saveGlobal = vi
      .spyOn(BlueprintDMSService, "saveGlobalRuleGroup")
      .mockResolvedValue(undefined as never);
    const service = createDmsService(client);

    const groups = await service.importRuleGroupToBlueprint(blueprintId, "lib-group-1", 0, []);
    await service.save(
      makeBlueprintDefinition({
        externalId: blueprintId,
        ruleGroups: groups,
        ruleBundles: [],
        shapeRuleGroups: {},
      }),
      { forceFullSave: true }
    );

    expect(saveGlobal).not.toHaveBeenCalled();
    vi.restoreAllMocks();
  });

  it("keeps the saved version of a shape that the next save leaves out", async () => {
    const shape1 = `${blueprintId}_shape_rect-1`;
    const shape2 = `${blueprintId}_shape_rect-2`;
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      canvasShapeRefsByBlueprint: {
        [blueprintId]: [
          { space: BLUEPRINT_SPACE, externalId: shape1 },
          { space: BLUEPRINT_SPACE, externalId: shape2 },
        ],
      },
    });
    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);
    const save = (ids: string[]) =>
      service.save(
        makeBlueprintDefinition({
          externalId: blueprintId,
          ornateShapes: ids.map((id) => ornateRect(id)),
          ruleGroups: [],
          ruleBundles: [],
          shapeRuleGroups: {},
        }),
        { forceFullSave: true }
      );
    const deletedIds = () =>
      deleteSpy.mock.calls
        .flatMap((call) => call[0] ?? [])
        .map((item) => (item as { externalId: string }).externalId);

    await save(["rect-1", "rect-2"]);
    // rect-2 is still on the canvas but can't be saved right now.
    service.setShapesToKeepOnSave(blueprintId, ["rect-2"]);
    await save(["rect-1"]);
    expect(deletedIds()).not.toContain(shape2);

    // Deleted by the user later: now it goes.
    service.setShapesToKeepOnSave(blueprintId, []);
    await save(["rect-1"]);
    expect(deletedIds()).toContain(shape2);
  });

  it("saves everything else when DMS rejects one shape, and reports that shape", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);
    const badId = `${blueprintId}_shape_rect-bad`;
    const upsert = vi.spyOn(client.instances, "upsert").mockImplementation(async (req) => {
      const items = (req as { items: { externalId: string }[] }).items;
      if (items.some((i) => i.externalId === badId)) {
        throw Object.assign(new Error("Invalid property value"), { status: 400 });
      }
      return { items: [] } as never;
    });
    const service = createDmsService(client);

    const result = await service.save(
      makeBlueprintDefinition({
        externalId: blueprintId,
        ornateShapes: [ornateRect("rect-1"), ornateRect("rect-bad"), ornateRect("rect-2")],
        ruleGroups: [],
        ruleBundles: [],
        shapeRuleGroups: {},
      }),
      { forceFullSave: true }
    );

    expect(result.rejectedShapes).toEqual([
      { ornateShapeId: "rect-bad", message: "Invalid property value" },
    ]);
    const written = upsert.mock.calls
      .filter(([req]) => {
        const items = (req as { items: { externalId: string }[] }).items;
        return !items.some((i) => i.externalId === badId);
      })
      .flatMap(([req]) => (req as { items: { externalId: string }[] }).items)
      .map((i) => i.externalId);
    expect(written).toEqual(
      expect.arrayContaining([`${blueprintId}_shape_rect-1`, `${blueprintId}_shape_rect-2`])
    );
  });

  it("throws BlueprintSaveSkippedError for incomplete rule graph saves", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: "bp-incomplete-rules",
      ruleGroups: [makeRuleGroup({ id: "rg-empty", rules: [] })],
      shapeRuleGroups: { "rect-1": ["rg-empty"] },
      ornateShapes: [ornateRect("rect-1")],
    });

    await expect(service.save(blueprint, { forceFullSave: true })).rejects.toBeInstanceOf(
      BlueprintSaveSkippedError
    );
  });

  it("proceeds with save when DMS shape count verification fails", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);
    const listSpy = vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      const viewId = (req as { sources?: Array<{ source?: { externalId?: string } }> }).sources?.[0]
        ?.source?.externalId;
      if (viewId === CANVAS_SHAPE_VIEW.externalId) {
        throw new Error("list unavailable");
      }
      return { items: [] } as never;
    });
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: "bp-list-fail",
      ornateShapes: [ornateRect("rect-1")],
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    await expect(service.save(blueprint, { forceFullSave: true })).resolves.toBeDefined();
    expect(listSpy).toHaveBeenCalled();
  });

  describe("canvas export smaller than the indexed DMS shape count", () => {
    function smallExportService() {
      const client = createMockCogniteClient({ project: "test-project" });
      setupPassiveDmsMocks(client);
      const blueprintId = "bp-incomplete-shapes";
      const manyShapeRefs = Array.from({ length: 60 }, (_, i) => ({
        space: BLUEPRINT_SPACE,
        externalId: `${blueprintId}_shape_${i}`,
      }));
      installDmsListMock(client, { canvasShapeRefsByBlueprint: { [blueprintId]: manyShapeRefs } });
      const blueprint = makeBlueprintDefinition({
        externalId: blueprintId,
        ornateShapes: [],
        ruleGroups: [],
        ruleBundles: [],
        shapeRuleGroups: {},
      });
      return { client, blueprintId, service: createDmsService(client), blueprint };
    }

    it("refuses the save when no user edit explains the missing shapes", async () => {
      const { client, service, blueprint } = smallExportService();
      await expect(service.save(blueprint, { forceFullSave: true })).rejects.toBeInstanceOf(
        BlueprintSaveSkippedError
      );
      expect(client.instances.upsert).not.toHaveBeenCalled();
    });

    it("saves when the user removed the shapes", async () => {
      const { service, blueprint } = smallExportService();
      await expect(
        service.save(blueprint, { forceFullSave: true, userEdit: true })
      ).resolves.toBeDefined();
    });
  });
});

describe("BlueprintDMSService.save (Last edited stamping)", () => {
  const blueprintId = "bp-last-edited";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  function setup() {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);
    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      lastOpened: 1_000,
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
    });
    const rootProps = (): Record<string, unknown> | undefined => {
      const items = upsert.mock.calls.flatMap((call) => call[0]?.items ?? []);
      const root = items.find(
        (item) => item.instanceType === "node" && item.externalId === blueprintId
      );
      return root?.sources?.[0]?.properties as Record<string, unknown> | undefined;
    };
    return { service, blueprint, upsert, rootProps };
  }

  it("stamps the first save of a new blueprint", async () => {
    const { service, blueprint, rootProps } = setup();

    const saved = await service.save({ ...blueprint, lastOpened: 0 }, { forceFullSave: true });

    expect(Date.parse(String(rootProps()?.lastOpened))).not.toBeNaN();
    expect(saved.lastOpened).toBeGreaterThan(1_000);
  });

  it("writes nothing and returns the stored time when nothing changed", async () => {
    const { service, blueprint, upsert } = setup();
    await service.save(blueprint, { forceFullSave: true });
    upsert.mockClear();

    const saved = await service.save(blueprint);

    expect(upsert).not.toHaveBeenCalled();
    expect(saved.lastOpened).toBe(1_000);
  });

  it("a system write leaves lastOpened out and keeps the stored time", async () => {
    const { service, blueprint, upsert, rootProps } = setup();
    await service.save(blueprint, { forceFullSave: true });
    upsert.mockClear();

    const saved = await service.save({ ...blueprint, description: "tidied by a system save" });

    expect(upsert).toHaveBeenCalled();
    expect(rootProps()).toBeDefined();
    expect(rootProps()).not.toHaveProperty("lastOpened");
    expect(saved.lastOpened).toBe(1_000);
  });

  it("never writes a 0 placeholder time", async () => {
    const { service, blueprint, upsert, rootProps } = setup();
    await service.save(blueprint, { forceFullSave: true });
    upsert.mockClear();

    await service.save({ ...blueprint, lastOpened: 0, description: "changed" });

    expect(rootProps()).not.toHaveProperty("lastOpened");
  });

  it("stamps a user edit that is written", async () => {
    const { service, blueprint, upsert, rootProps } = setup();
    await service.save(blueprint, { forceFullSave: true });
    upsert.mockClear();

    service.markUserEdit(blueprintId);
    const saved = await service.save({ ...blueprint, description: "edited by the user" });

    expect(Date.parse(String(rootProps()?.lastOpened))).not.toBeNaN();
    expect(saved.lastOpened).toBeGreaterThan(1_000);
  });

  it("stamps when the save carries the userEdit option", async () => {
    const { service, blueprint, upsert, rootProps } = setup();
    await service.save(blueprint, { forceFullSave: true });
    upsert.mockClear();

    await service.save({ ...blueprint, description: "edited" }, { userEdit: true });

    expect(rootProps()).toHaveProperty("lastOpened");
  });

  it("stamps a rule-only user edit", async () => {
    const { service, blueprint, upsert, rootProps } = setup();
    await service.save(blueprint, { forceFullSave: true });
    upsert.mockClear();

    service.markUserEdit(blueprintId);
    await service.save({
      ...blueprint,
      ruleGroups: [makeRuleGroup({ id: "rg-new", name: "New group", rules: [] })],
    });

    expect(rootProps()).toHaveProperty("lastOpened");
  });

  it("an edit that netted out to nothing does not stamp a later system write", async () => {
    const { service, blueprint, upsert, rootProps } = setup();
    await service.save(blueprint, { forceFullSave: true });
    upsert.mockClear();

    service.markUserEdit(blueprintId);
    await service.save(blueprint);
    expect(upsert).not.toHaveBeenCalled();

    await service.save({ ...blueprint, description: "tidied by a system save" });

    expect(rootProps()).not.toHaveProperty("lastOpened");
  });

  it("a user mark is spent by the save that wrote it", async () => {
    const { service, blueprint, upsert, rootProps } = setup();
    await service.save(blueprint, { forceFullSave: true });
    upsert.mockClear();

    service.markUserEdit(blueprintId);
    await service.save({ ...blueprint, description: "first" });
    upsert.mockClear();
    // The first save spent its mark; a plain follow-up write is a system write again.
    await service.save({ ...blueprint, description: "second" });

    expect(rootProps()).not.toHaveProperty("lastOpened");
  });
});

describe("BlueprintDMSService per-blueprint dirty baseline and MRU cache", () => {
  it("keeps separate baselines per blueprint so saving a copy does not bust source baseline", () => {
    const harness = createDirtyFilterHarness();
    const bpA = "bp-source";
    const bpB = "bp-copy";
    const sharedShapeA = nodeItem(`${bpA}_shape_1`, { x: 10 });
    const sharedShapeB = nodeItem(`${bpB}_shape_1`, { x: 10 });
    const rootA = nodeItem(bpA, { name: "Original" });
    const rootB = nodeItem(bpB, { name: "Copy" });

    // Prime bpA
    harness.lastSavedItemMap.set(bpA, harness.buildUpsertSnapshotMap([sharedShapeA, rootA]));
    // Prime bpB (saving a copy)
    harness.lastSavedItemMap.set(bpB, harness.buildUpsertSnapshotMap([sharedShapeB, rootB]));

    // Saving bpA with only a name change: only rootA is dirty, sharedShapeA is not dirty
    const rootAUpdated = nodeItem(bpA, { name: "Original Renamed" });
    const { itemsToUpsert, changedCount } = harness.filterDirtyUpsertItems(
      [sharedShapeA, rootAUpdated],
      bpA
    );

    expect(changedCount).toBe(1);
    expect(itemsToUpsert.map((i) => i.externalId)).toEqual([bpA]);
  });

  it("retains at most 5 MRU blueprint baselines and evicts the oldest", () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client);
    type BaselineInternals = {
      rememberSavedItemMap: (id: string, map: Map<string, string>) => void;
      getSavedItemMap: (id: string) => Map<string, string> | undefined;
      lastSavedItemMap: Map<string, Map<string, string>>;
    };
    const internal = service as unknown as BaselineInternals;

    for (let i = 1; i <= 6; i++) {
      const map = new Map<string, string>([[`key-${i}`, `val-${i}`]]);
      internal.rememberSavedItemMap(`bp-${i}`, map);
    }

    expect(internal.lastSavedItemMap.size).toBe(5);
    expect(internal.getSavedItemMap("bp-1")).toBeUndefined();
    expect(internal.getSavedItemMap("bp-2")).toBeDefined();
    expect(internal.getSavedItemMap("bp-6")).toBeDefined();
  });
});

describe("BlueprintDMSService.syncRulesWithinGroupsBeforeSave", () => {
  type SyncRulesInternals = {
    syncRulesWithinGroupsBeforeSave: (
      blueprintExternalId: string,
      blueprint: BlueprintDefinition
    ) => Promise<void>;
    rememberSavedRuleIdsForBlueprint: (
      blueprintExternalId: string,
      ruleGroups: RuleGroup[]
    ) => void;
  };

  it("makes no list calls when no rule was removed since baseline", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const listSpy = vi.spyOn(client.instances, "list");
    const service = createDmsService(client);
    const internal = service as unknown as SyncRulesInternals;

    const group: RuleGroup = {
      id: "rg-1",
      name: "Group 1",
      isGlobal: false,
      rules: [
        makeRule({ id: "r-1", expression: "true" }),
        makeRule({ id: "r-2", expression: "false" }),
      ],
    };
    internal.rememberSavedRuleIdsForBlueprint("bp-1", [group]);

    const bp = makeBlueprintDefinition({
      externalId: "bp-1",
      ruleGroups: [group],
    });

    await internal.syncRulesWithinGroupsBeforeSave("bp-1", bp);
    expect(listSpy).not.toHaveBeenCalled();
  });

  it("makes batched call when a rule was removed and deletes orphans via resilient delete", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client);
    const internal = service as unknown as SyncRulesInternals;

    const initialGroup: RuleGroup = {
      id: "rg-1",
      name: "Group 1",
      isGlobal: false,
      rules: [
        makeRule({ id: "r-1", expression: "true" }),
        makeRule({ id: "r-2", expression: "false" }),
      ],
    };
    internal.rememberSavedRuleIdsForBlueprint("bp-1", [initialGroup]);

    const updatedGroup: RuleGroup = {
      ...initialGroup,
      rules: [makeRule({ id: "r-1", expression: "true" })],
    };
    const bp = makeBlueprintDefinition({
      externalId: "bp-1",
      ruleGroups: [updatedGroup],
    });

    const r1Node = ruleNode("r-1", "rg-1");
    const r2Node = ruleNode("r-2", "rg-1");
    const listSpy = vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      if (req && "sources" in req) {
        return { items: [r1Node, r2Node] } as never;
      }
      return { items: [] } as never;
    });
    const deleteSpy = vi.spyOn(client.instances, "delete").mockResolvedValue({} as never);

    await internal.syncRulesWithinGroupsBeforeSave("bp-1", bp);

    expect(listSpy).toHaveBeenCalledWith(
      expect.objectContaining({
        filter: expect.objectContaining({
          in: expect.objectContaining({
            values: [{ space: BLUEPRINT_SPACE, externalId: "rg-1" }],
          }),
        }),
      })
    );
    expect(deleteSpy).toHaveBeenCalledWith(
      expect.arrayContaining([
        expect.objectContaining({
          externalId: "r-2",
        }),
      ])
    );
  });

  it("deletes the rules of a group whose last rule was removed", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client);
    const internal = service as unknown as SyncRulesInternals & {
      ruleLoadCompleteByBlueprintId: Map<string, boolean>;
    };
    internal.ruleLoadCompleteByBlueprintId.set("bp-1", true);
    const group: RuleGroup = {
      id: "rg-1",
      name: "Group 1",
      isGlobal: false,
      rules: [makeRule({ id: "r-1", expression: "true" })],
    };
    internal.rememberSavedRuleIdsForBlueprint("bp-1", [group]);
    const bp = makeBlueprintDefinition({
      externalId: "bp-1",
      ruleGroups: [{ ...group, rules: [] }],
    });
    vi.spyOn(client.instances, "list").mockResolvedValue({
      items: [ruleNode("r-1", "rg-1")],
    } as never);
    const deleteSpy = vi.spyOn(client.instances, "delete").mockResolvedValue({} as never);

    await internal.syncRulesWithinGroupsBeforeSave("bp-1", bp);

    expect(deleteSpy).toHaveBeenCalledWith(
      expect.arrayContaining([expect.objectContaining({ externalId: "r-1" })])
    );
  });
});

describe("BlueprintDMSService newBlueprint save option", () => {
  it.each([false, true])(
    "reparents without duplicate instances or missing rule-edge starts (rules=%s)",
    async (assigned) => {
      const client = createMockCogniteClient({ project: "test-project" });
      setupPassiveDmsMocks(client);
      const service = createDmsService(client);
      const stored = new Map<string, InstancesUpsertItem>();
      let rejectWrapper = false;
      vi.spyOn(client.instances, "upsert").mockImplementation(async (request) => {
        if (rejectWrapper && request.items.some((n) => n.externalId === wrapperId))
          throw new Error("offline");
        for (const n of request.items) {
          if (
            n.instanceType === "edge" &&
            n.type.externalId === SHAPE_HAS_RULE_GROUP_EDGE.externalId
          )
            expect(stored.has(n.startNode.externalId)).toBe(true);
          stored.set(n.externalId, n);
        }
        return { items: [] } as never;
      });
      vi.spyOn(client.instances, "delete").mockImplementation(async (request) => {
        for (const n of request) stored.delete(n.externalId);
        return {} as never;
      });
      const item = ornateRect("item");
      const itemId = "bp-1_shape_item";
      const wrapperId = "bp-1_shape_drawings-sheet";
      const bp = makeBlueprintDefinition({
        externalId: "bp-1",
        ornateShapes: [item],
        ruleGroups: assigned
          ? [makeRuleGroup({ id: "rg-1", rules: [makeRule({ id: "rule-1" })] })]
          : [],
        shapeRuleGroups: assigned ? { item: ["rg-1"] } : {},
      });
      const internals = service as unknown as {
        listCanvasShapeRefsByBlueprintRelation(id: string): Promise<DirectRelation[]>;
      };
      vi.spyOn(internals, "listCanvasShapeRefsByBlueprintRelation").mockImplementation(async () =>
        [...stored.values()]
          .filter((n) => n.externalId === itemId || n.externalId === wrapperId)
          .map((n) => ({ externalId: n.externalId, space: n.space }))
      );
      await service.save(bp, { newBlueprint: true });
      expect(stored.has(itemId)).toBe(true);
      const wrapper = {
        className: "Group",
        attrs: { id: "drawings-sheet", type: "GROUP" as const, wrapsFileId: "sheet" },
        children: [item],
      };
      rejectWrapper = true;
      await expect(service.save({ ...bp, ornateShapes: [wrapper] })).rejects.toThrow("offline");
      expect(stored.has(itemId)).toBe(true);
      rejectWrapper = false;
      await service.save({ ...bp, ornateShapes: [wrapper] });
      const props = (id: string) => {
        const n = stored.get(id);
        return n?.instanceType === "node" ? n.sources?.[0].properties : undefined;
      };
      if (assigned) {
        expect(props(itemId)?.parentShapeId).toBe(wrapperId);
        expect(props(wrapperId)?.shapeConfig).toMatchObject({ children: [] });
        expect([...stored.values()]).toContainEqual(
          expect.objectContaining({ startNode: { space: BLUEPRINT_SPACE, externalId: itemId } })
        );
      } else {
        expect(stored.has(itemId)).toBe(false);
        expect(props(wrapperId)?.shapeConfig).toMatchObject({ children: [item] });
      }
      await service.save(bp);
      expect(props(itemId)?.parentShapeId).toBeNull();
      expect(stored.has(wrapperId)).toBe(false);
    }
  );

  it("skips syncRuleGraphBeforeSave, syncCanvasShapesBeforeSave, and the incomplete-export shape listing guard", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    const listSpy = vi.spyOn(client.instances, "list");
    const querySpy = vi.spyOn(client.instances, "query");
    vi.spyOn(client.instances, "upsert").mockResolvedValue({ items: [] } as never);

    const service = createDmsService(client);
    const bp = makeBlueprintDefinition({
      externalId: "bp-new",
      name: "Brand New Copy",
      ornateShapes: [ornateRect("rect-1")],
      ruleGroups: [
        {
          id: "rg-1",
          name: "Local Group",
          isGlobal: false,
          rules: [makeRule({ id: "r-1", expression: "true" })],
        },
      ],
    });

    await service.save(bp, { newBlueprint: true });

    expect(listSpy).not.toHaveBeenCalled();
    expect(querySpy).not.toHaveBeenCalled();
  });

  it("paginates bundle-sync edges, delete edges, and per-bundle member edges across cursors", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);

    // 1. bundle-sync edges (syncRuleBundlesBeforeSave)
    const bundleSyncCursors: Array<string | undefined> = [];
    vi.spyOn(client.instances, "list").mockImplementation((async (req: {
      instanceType?: string;
      filter?: unknown;
      cursor?: string;
    }) => {
      const filterStr = JSON.stringify(req.filter ?? {});
      if (
        req.instanceType === "edge" &&
        filterStr.includes(BLUEPRINT_HAS_RULE_BUNDLE_EDGE.externalId)
      ) {
        bundleSyncCursors.push(req.cursor);
        if (!req.cursor) {
          return {
            items: [
              {
                space: BLUEPRINT_SPACE,
                externalId: "e-bundle-1",
                endNode: { space: BLUEPRINT_SPACE, externalId: "bundle-1" },
              },
            ],
            nextCursor: "bundle-sync-p2",
          };
        }
        return {
          items: [
            {
              space: BLUEPRINT_SPACE,
              externalId: "e-bundle-2",
              endNode: { space: BLUEPRINT_SPACE, externalId: "bundle-2" },
            },
          ],
        };
      }
      return { items: [] };
    }) as never);
    vi.spyOn(client.instances, "delete").mockResolvedValue({ items: [] } as never);

    const service = createDmsService(client);
    const internals = service as unknown as {
      syncRuleBundlesBeforeSave(id: string, bp: BlueprintDefinition): Promise<void>;
      loadRuleBundles(id: string): Promise<unknown[]>;
    };
    await internals.syncRuleBundlesBeforeSave(
      "bp-1",
      makeBlueprintDefinition({ externalId: "bp-1", ruleBundles: [] })
    );
    expect(bundleSyncCursors).toEqual([undefined, "bundle-sync-p2"]);

    // 2. delete edges (deleteBlueprint -> BLUEPRINT_HAS_RULE_GROUP_EDGE)
    const deleteEdgeCursors: Array<string | undefined> = [];
    vi.spyOn(client.instances, "retrieve").mockResolvedValue({
      items: [digitalBlueprintNode("bp-del", "To Delete")],
    } as never);
    vi.spyOn(client.instances, "list").mockImplementation((async (req: {
      instanceType?: string;
      filter?: unknown;
      cursor?: string;
    }) => {
      const filterStr = JSON.stringify(req.filter ?? {});
      if (
        req.instanceType === "edge" &&
        filterStr.includes(BLUEPRINT_HAS_RULE_GROUP_EDGE.externalId)
      ) {
        deleteEdgeCursors.push(req.cursor);
        if (!req.cursor) {
          return {
            items: [{ space: BLUEPRINT_SPACE, externalId: "e-rg-1" }],
            nextCursor: "del-rg-p2",
          };
        }
        return { items: [{ space: BLUEPRINT_SPACE, externalId: "e-rg-2" }] };
      }
      return { items: [] };
    }) as never);
    await service.delete("bp-del", { discardFailedCopy: true });
    expect(deleteEdgeCursors).toEqual([undefined, "del-rg-p2"]);

    // 3. per-bundle members (loadRuleBundles fallback -> BUNDLE_HAS_RULE_GROUP_EDGE)
    const memberEdgeCursors: Array<string | undefined> = [];
    vi.spyOn(client.instances, "query").mockRejectedValueOnce(new Error("query unavailable"));
    vi.spyOn(client.instances, "retrieve").mockResolvedValue({
      items: [
        cdfNode("bundle-1", BLUEPRINT_RULE_BUNDLE_VIEW, {
          name: "Bundle 1",
          description: "",
        }),
      ],
    } as never);
    vi.spyOn(client.instances, "list").mockImplementation((async (req: {
      instanceType?: string;
      filter?: unknown;
      cursor?: string;
    }) => {
      const filterStr = JSON.stringify(req.filter ?? {});
      if (
        req.instanceType === "edge" &&
        filterStr.includes(BLUEPRINT_HAS_RULE_BUNDLE_EDGE.externalId)
      ) {
        return {
          items: [
            {
              space: BLUEPRINT_SPACE,
              externalId: "e-bp-b1",
              endNode: { space: BLUEPRINT_SPACE, externalId: "bundle-1" },
            },
          ],
        };
      }
      if (
        req.instanceType === "edge" &&
        filterStr.includes(BUNDLE_HAS_RULE_GROUP_EDGE.externalId)
      ) {
        memberEdgeCursors.push(req.cursor);
        if (!req.cursor) {
          return {
            items: [
              {
                space: BLUEPRINT_SPACE,
                externalId: "e-b1-rg1",
                endNode: { space: BLUEPRINT_SPACE, externalId: "rg-1" },
              },
            ],
            nextCursor: "member-p2",
          };
        }
        return {
          items: [
            {
              space: BLUEPRINT_SPACE,
              externalId: "e-b1-rg2",
              endNode: { space: BLUEPRINT_SPACE, externalId: "rg-2" },
            },
          ],
        };
      }
      return { items: [] };
    }) as never);

    await internals.loadRuleBundles("bp-1");
    expect(memberEdgeCursors).toEqual([undefined, "member-p2"]);
  });
});
