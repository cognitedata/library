import {
  type AppSettings,
  mergeBundledAndDmsDataModelSettings,
} from "@/Blueprint/service/app-settings.service";
import { getBlueprintUserExternalId } from "@/Blueprint/service/blueprint-dms-helpers";
import BlueprintDMSService, {
  type BlueprintSaveOptions,
} from "@/Blueprint/service/blueprint-dms.service";
import { BlueprintSaveSkippedError } from "@/Blueprint/service/cdf-error-utils";
import type { BlueprintDefinition, RuleBundle, RuleGroup, User } from "@/Blueprint/typings";
import {
  makeBlueprintDefinition,
  makeBlueprintReference,
  makeRule,
  makeRuleGroup,
} from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { ViewReference } from "@/utils/cdf";
import type { DirectRelation } from "@/utils/cdf/blueprint-types";
import {
  ACCESS_RIGHT_VIEW,
  APP_SETTINGS_INSTANCE_EXTERNAL_ID,
  APP_SETTINGS_VIEW,
  APP_SETTINGS_VIEW_V3,
  BACKGROUND_FILE_VIEW,
  BLUEPRINT_COMMENT_VIEW,
  BLUEPRINT_HAS_RULE_BUNDLE_EDGE,
  BLUEPRINT_HAS_RULE_GROUP_EDGE,
  BLUEPRINT_HAS_RULE_SET_EDGE,
  BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW,
  BLUEPRINT_RULE_BUNDLE_VIEW,
  BLUEPRINT_RULE_GROUP_CONFIG_VIEW,
  BLUEPRINT_RULE_GROUP_VIEW,
  BLUEPRINT_RULE_OUTPUT_VIEW,
  BLUEPRINT_RULE_SET_LEGACY_VIEW,
  BLUEPRINT_RULE_VIEW,
  BLUEPRINT_SPACE,
  BLUEPRINT_USER_VIEW,
  BUNDLE_HAS_RULE_GROUP_EDGE,
  CANVAS_SHAPE_VIEW,
  DIGITAL_BLUEPRINT_VIEW,
  SHAPE_HAS_RULE_GROUP_EDGE,
  SMART_TAG_VIEW,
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

function edgeItem(externalId: string): InstancesUpsertItem {
  return {
    instanceType: "edge",
    externalId,
    space: BLUEPRINT_SPACE,
    type: { space: BLUEPRINT_SPACE, externalId: "shape.hasRuleGroup" },
    startNode: { space: BLUEPRINT_SPACE, externalId: "shape-a" },
    endNode: { space: BLUEPRINT_SPACE, externalId: "group-a" },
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
  shapeRuleSets?: Record<string, string[]> | string;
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
    ...(options.shapeRuleSets !== undefined ? { shapeRuleSets: options.shapeRuleSets } : {}),
    ...(options.createdBy
      ? { createdBy: { space: BLUEPRINT_SPACE, externalId: options.createdBy.externalId } }
      : {}),
  });
}

function blueprintUserNode(userId: string, email: string) {
  return cdfNode(userId, BLUEPRINT_USER_VIEW, { email, externalId: userId });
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

function canvasShapeNode(
  dmsShapeId: string,
  blueprintId: string,
  ornateId = "rect-1",
  opts: {
    defaultFill?: string;
    coreTimeseriesExternalId?: string;
    parentShapeId?: string;
  } = {}
) {
  return cdfNode(dmsShapeId, CANVAS_SHAPE_VIEW, {
    blueprint: { space: BLUEPRINT_SPACE, externalId: blueprintId },
    shapeType: "RECT",
    className: "Rect",
    x: 10,
    y: 20,
    width: 100,
    height: 50,
    ...(opts.defaultFill ? { defaultFill: opts.defaultFill } : {}),
    ...(opts.parentShapeId ? { parentShapeId: opts.parentShapeId } : {}),
    shapeConfig: {
      id: ornateId,
      className: "Rect",
      attrs: {
        id: ornateId,
        x: 10,
        y: 20,
        width: 100,
        height: 50,
        ...(opts.coreTimeseriesExternalId
          ? { coreTimeseriesExternalId: opts.coreTimeseriesExternalId }
          : {}),
      },
      children: [],
      ...(opts.coreTimeseriesExternalId
        ? { coreTimeseriesExternalId: opts.coreTimeseriesExternalId }
        : {}),
    },
  });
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

function ruleNodeWithTypedOutput(
  ruleId: string,
  ruleGroupId: string,
  outputId: string,
  opts: { name?: string; fill?: string } = {}
) {
  return cdfNode(ruleId, BLUEPRINT_RULE_VIEW, {
    name: opts.name ?? "Test rule",
    expression: "value > 10",
    output: {},
    outputTyped: { space: BLUEPRINT_SPACE, externalId: outputId },
    ruleGroup: { space: BLUEPRINT_SPACE, externalId: ruleGroupId },
    priority: 1,
  });
}

function ruleOutputNode(outputId: string, fill = "#ff0000") {
  return cdfNode(outputId, BLUEPRINT_RULE_OUTPUT_VIEW, { fill });
}

function ruleBundleNode(
  bundleId: string,
  name = "Global Bundle",
  opts: { description?: string; isGlobal?: boolean; bulkApply?: boolean } = {}
) {
  return cdfNode(bundleId, BLUEPRINT_RULE_BUNDLE_VIEW, {
    name,
    isGlobal: opts.isGlobal ?? true,
    bulkApply: opts.bulkApply ?? true,
    ...(opts.description ? { description: opts.description } : {}),
  });
}

function ruleBundleConfigNode(configId: string, blueprintId: string, bundleId: string) {
  return cdfNode(configId, BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW, {
    blueprint: { space: BLUEPRINT_SPACE, externalId: blueprintId },
    ruleBundle: { space: BLUEPRINT_SPACE, externalId: bundleId },
    enabled: true,
    displayOrder: 0,
  });
}

function accessRightNode(arId: string, userId: string, accessLevel: "READ" | "WRITE" = "READ") {
  return cdfNode(arId, ACCESS_RIGHT_VIEW, {
    user: { space: BLUEPRINT_SPACE, externalId: userId },
    accessLevel,
  });
}

function smartTagNode(tagId: string) {
  return cdfNode(tagId, SMART_TAG_VIEW, {
    label: "Pressure tag",
    linkedResourceExternalId: "ts-pressure",
    linkedResourceSpace: "sp_dm",
    linkedResourceType: "TIMESERIES",
    positionX: 10,
    positionY: 20,
    pointerX: 30,
    pointerY: 40,
    color: "#00aa00",
    sticky: true,
  });
}

function backgroundFileNode(fileId: string) {
  return cdfNode(fileId, BACKGROUND_FILE_VIEW, {
    fileExternalId: "cdf-file-1",
    instanceSpace: "sp_dm",
    x: 0,
    y: 0,
    width: 800,
    height: 600,
    fileType: "PDF",
    pageNumber: 1,
  });
}

function shapeHasRuleGroupEdge(edgeId: string, shapeDmsId: string, ruleGroupId: string) {
  return {
    instanceType: "edge" as const,
    externalId: edgeId,
    space: BLUEPRINT_SPACE,
    startNode: { space: BLUEPRINT_SPACE, externalId: shapeDmsId },
    endNode: { space: BLUEPRINT_SPACE, externalId: ruleGroupId },
    type: SHAPE_HAS_RULE_GROUP_EDGE,
  };
}

function ornateRect(id: string) {
  return {
    className: "Rect",
    attrs: { id, x: 10, y: 20, width: 100, height: 50 },
    children: [],
  };
}

function blueprintCommentNode(
  commentId: string,
  blueprintId: string,
  opts: {
    shapeId?: string;
    parentCommentExternalId?: string;
    text?: string;
    authorEmail?: string;
    createdAt?: string;
    resolved?: boolean;
    mentionedEmails?: string[];
  } = {}
) {
  return cdfNode(commentId, BLUEPRINT_COMMENT_VIEW, {
    blueprint: { space: BLUEPRINT_SPACE, externalId: blueprintId },
    ...(opts.shapeId ? { shape: { space: BLUEPRINT_SPACE, externalId: opts.shapeId } } : {}),
    ...(opts.parentCommentExternalId
      ? { parentComment: { space: BLUEPRINT_SPACE, externalId: opts.parentCommentExternalId } }
      : {}),
    text: opts.text ?? "Comment text",
    authorEmail: opts.authorEmail ?? "test@example.com",
    createdAt: opts.createdAt ?? "2025-06-01T10:00:00.000Z",
    resolved: opts.resolved ?? false,
    mentionedEmails: opts.mentionedEmails ?? [],
  });
}

function blueprintHasRuleBundleEdge(edgeId: string, blueprintId: string, bundleId: string) {
  return {
    instanceType: "edge" as const,
    externalId: edgeId,
    space: BLUEPRINT_SPACE,
    startNode: { space: BLUEPRINT_SPACE, externalId: blueprintId },
    endNode: { space: BLUEPRINT_SPACE, externalId: bundleId },
    type: BLUEPRINT_HAS_RULE_BUNDLE_EDGE,
  };
}

function bundleHasRuleGroupEdge(edgeId: string, bundleId: string, ruleGroupId: string) {
  return {
    instanceType: "edge" as const,
    externalId: edgeId,
    space: BLUEPRINT_SPACE,
    startNode: { space: BLUEPRINT_SPACE, externalId: bundleId },
    endNode: { space: BLUEPRINT_SPACE, externalId: ruleGroupId },
    type: BUNDLE_HAS_RULE_GROUP_EDGE,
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

function blueprintHasRuleSetEdge(edgeId: string, blueprintId: string, ruleSetId: string) {
  return {
    instanceType: "edge" as const,
    externalId: edgeId,
    space: BLUEPRINT_SPACE,
    startNode: { space: BLUEPRINT_SPACE, externalId: blueprintId },
    endNode: { space: BLUEPRINT_SPACE, externalId: ruleSetId },
    type: BLUEPRINT_HAS_RULE_SET_EDGE,
  };
}

function ruleSetNode(ruleSetId: string, name = "Legacy rule set") {
  return cdfNode(ruleSetId, BLUEPRINT_RULE_SET_LEGACY_VIEW, { name });
}

function legacyRuleNode(ruleId: string, ruleSetId: string) {
  return cdfNode(ruleId, BLUEPRINT_RULE_VIEW, {
    name: "Legacy rule",
    expression: "value > 0",
    output: { fill: "#112233" },
    ruleSet: { space: BLUEPRINT_SPACE, externalId: ruleSetId },
    priority: 1,
  });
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

function isBlueprintHasRuleSetEdgeList(req: { instanceType?: string; filter?: unknown }): boolean {
  if (req.instanceType !== "edge") return false;
  const filterText = JSON.stringify(req.filter ?? {});
  return filterText.includes(BLUEPRINT_HAS_RULE_SET_EDGE.externalId);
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
    if (isBlueprintHasRuleSetEdgeList(req)) {
      return { items: fixture.blueprintHasRuleSetEdges ?? [] } as never;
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
      if (viewId === BLUEPRINT_COMMENT_VIEW.externalId) {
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
  vi.spyOn(client.instances, "query").mockRejectedValue(
    new Error("DMS query unavailable in unit test")
  );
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

describe("BlueprintDMSService.save dirty filter", () => {
  const blueprintId = "bp-test";

  it("returns all items when forceFullSave is true", () => {
    const harness = createDirtyFilterHarness();
    const items = [nodeItem("shape-1"), nodeItem(blueprintId), edgeItem("edge-1")];
    harness.lastSavedItemMap.set(blueprintId, harness.buildUpsertSnapshotMap(items));

    const { itemsToUpsert, changedCount } = harness.filterDirtyUpsertItems(items, blueprintId, {
      forceFullSave: true,
    });

    expect(changedCount).toBe(items.length);
    expect(itemsToUpsert).toEqual(items);
  });

  it("returns empty list when nothing changed since last save", () => {
    const harness = createDirtyFilterHarness();
    const items = [nodeItem("shape-1"), nodeItem(blueprintId), edgeItem("edge-1")];
    harness.lastSavedItemMap.set(blueprintId, harness.buildUpsertSnapshotMap(items));

    const { itemsToUpsert, changedCount } = harness.filterDirtyUpsertItems(items, blueprintId);

    expect(changedCount).toBe(0);
    expect(itemsToUpsert).toEqual([]);
  });

  it("includes root node and the changed shape, but not unchanged edges", () => {
    const harness = createDirtyFilterHarness();
    const before = [nodeItem("shape-1", { x: 1 }), nodeItem(blueprintId), edgeItem("edge-1")];
    harness.lastSavedItemMap.set(blueprintId, harness.buildUpsertSnapshotMap(before));

    const after = [nodeItem("shape-1", { x: 2 }), nodeItem(blueprintId), edgeItem("edge-1")];
    const { itemsToUpsert, changedCount } = harness.filterDirtyUpsertItems(after, blueprintId);

    expect(changedCount).toBe(1);
    // Root node is always included for relation-list consistency; the unchanged edge is not
    // re-upserted (edges are content-addressable and already persisted).
    expect(itemsToUpsert.map((item) => item.externalId).sort()).toEqual(
      [blueprintId, "shape-1"].sort()
    );
  });

  it("does not mark a shape dirty when only its zIndex (array position) changes", () => {
    const harness = createDirtyFilterHarness();
    const before = [nodeItem("shape-1", { x: 1, zIndex: 32 }), nodeItem(blueprintId)];
    harness.lastSavedItemMap.set(blueprintId, harness.buildUpsertSnapshotMap(before));

    // Same shape, different array-position zIndex (as ornate re-export produces) — must be a no-op.
    const after = [nodeItem("shape-1", { x: 1, zIndex: 0 }), nodeItem(blueprintId)];
    const { itemsToUpsert, changedCount } = harness.filterDirtyUpsertItems(after, blueprintId);

    expect(changedCount).toBe(0);
    expect(itemsToUpsert).toEqual([]);
  });

  it("treats all items as dirty when lastSavedItemMap is empty", () => {
    const harness = createDirtyFilterHarness();
    const items = [nodeItem("shape-1"), nodeItem(blueprintId), edgeItem("edge-1")];

    const { itemsToUpsert, changedCount } = harness.filterDirtyUpsertItems(items, blueprintId);

    expect(changedCount).toBe(items.length);
    expect(itemsToUpsert).toEqual(items);
  });
});

describe("BlueprintDMSService.loadAppConfig", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("returns null when client has no project", async () => {
    const client = createMockCogniteClient({ project: "" });
    await expect(BlueprintDMSService.loadAppConfig(client)).resolves.toBeNull();
  });

  it("returns null when instances.retrieve returns no items", async () => {
    const retrieve = vi.fn().mockResolvedValue({ items: [] });
    const client = createMockCogniteClient({
      project: "my-project",
      instances: { retrieve } as unknown as CogniteClient["instances"],
    });

    await expect(BlueprintDMSService.loadAppConfig(client)).resolves.toBeNull();
    expect(retrieve).toHaveBeenCalled();
  });

  it("returns null when instances.retrieve throws", async () => {
    const retrieve = vi.fn().mockRejectedValue(new Error("dms"));
    const client = createMockCogniteClient({
      project: "my-project",
      instances: { retrieve } as unknown as CogniteClient["instances"],
    });

    await expect(BlueprintDMSService.loadAppConfig(client)).resolves.toBeNull();
  });
});

describe("BlueprintDMSService.load (critical path)", () => {
  const blueprintId = "bp-load-1";
  const shapeDmsId = `${blueprintId}_shape_rect-1`;
  const ruleGroupId = "rg-pressure";
  const ruleId = "rule-over-limit";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("maps a realistic DMS blueprint fixture into a BlueprintDefinition", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      canvasShapes: [canvasShapeNode(shapeDmsId, blueprintId)],
    });
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "Bridge Drawing"),
    });

    const service = createDmsService(client);
    const { definition, reference } = await service.load(blueprintId);

    expect(definition).toMatchObject({
      externalId: blueprintId,
      name: "Bridge Drawing",
      ruleGroups: [],
    });
    expect(definition.ornateShapes).toHaveLength(1);
    expect(definition.ornateShapes[0]?.attrs?.id).toBe("rect-1");
    expect(reference).toMatchObject({
      externalId: blueprintId,
      name: "Bridge Drawing",
    });
  });

  it("loads rule groups from blueprint.hasRuleGroup edges and rule nodes", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleGroupEdges: [
        blueprintHasRuleGroupEdge("edge-bp-rg", blueprintId, ruleGroupId),
      ],
      rulesForGroups: [ruleNode(ruleId, ruleGroupId)],
      ruleGroupConfigs: [ruleGroupConfigNode("cfg-rg", blueprintId, ruleGroupId)],
    });
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId),
      [ruleGroupId]: ruleGroupNode(ruleGroupId, "Pressure limits"),
    });

    const service = createDmsService(client);
    const { definition } = await service.load(blueprintId);

    expect(definition.ruleGroups).toHaveLength(1);
    const loadedGroup = definition.ruleGroups?.[0];
    expect(loadedGroup).toMatchObject({
      id: ruleGroupId,
      name: "Pressure limits",
      enabled: true,
    });
    expect(loadedGroup?.rules).toHaveLength(1);
    expect(loadedGroup?.rules?.[0]).toMatchObject({
      id: ruleId,
      expression: "true",
    });
  });
});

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

describe("BlueprintDMSService.syncRuleGroupsBeforeSave (via save)", () => {
  const blueprintId = "bp-sync-rg";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("does not delete blueprint.hasRuleGroup edges when DMS returns none", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, { blueprintHasRuleGroupEdges: [] });

    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      ruleGroups: [makeRuleGroup({ id: "rg-kept", name: "Kept group" })],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    await service.save(blueprint, { forceFullSave: true });

    const deletedEdges = deleteSpy.mock.calls.flatMap((call) => call[0] ?? []);
    expect(
      deletedEdges.some(
        (item) =>
          item && typeof item === "object" && "instanceType" in item && item.instanceType === "edge"
      )
    ).toBe(false);
  });

  it("deletes only removed blueprint.hasRuleGroup edges when DMS has stale links", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleGroupEdges: [
        blueprintHasRuleGroupEdge("edge-kept", blueprintId, "rg-kept"),
        blueprintHasRuleGroupEdge("edge-removed", blueprintId, "rg-removed"),
      ],
    });

    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      ruleGroups: [makeRuleGroup({ id: "rg-kept", name: "Kept group" })],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    await service.save(blueprint, { forceFullSave: true });

    const deletedEdges = deleteSpy.mock.calls.flatMap((call) => call[0] ?? []);
    expect(deletedEdges).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          instanceType: "edge",
          externalId: "edge-removed",
        }),
      ])
    );
    expect(deletedEdges).not.toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          instanceType: "edge",
          externalId: "edge-kept",
        }),
      ])
    );
  });

  it("fails the save when deleting a removed group's edge fails", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleGroupEdges: [
        blueprintHasRuleGroupEdge("edge-removed", blueprintId, "rg-removed"),
      ],
    });
    vi.spyOn(client.instances, "delete").mockRejectedValue(
      Object.assign(new Error("delete failed"), { status: 400 })
    );
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      ruleGroups: [makeRuleGroup({ id: "rg-kept", name: "Kept group" })],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    await expect(service.save(blueprint, { forceFullSave: true })).rejects.toThrow();
  });

  it("deletes a removed group's link edge and config by id when the edge list misses it", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, { blueprintHasRuleGroupEdges: [] });
    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);
    service.markRuleGroupsRemoved(blueprintId, ["rg-gone"]);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      ruleGroups: [makeRuleGroup({ id: "rg-kept", name: "Kept group" })],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    await service.save(blueprint, { forceFullSave: true });

    const deleted = deleteSpy.mock.calls.flatMap((call) => call[0] ?? []);
    expect(deleted).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          instanceType: "edge",
          externalId: `${blueprintId}_hasRuleGroup_rg-gone`,
        }),
        expect.objectContaining({
          instanceType: "node",
          externalId: `${blueprintId}_rgcfg_rg-gone`,
        }),
      ])
    );
    // Only this blueprint's link: never the group's own node (a library group is shared).
    expect(deleted).not.toEqual(
      expect.arrayContaining([expect.objectContaining({ externalId: "rg-gone" })])
    );

    deleteSpy.mockClear();
    await service.save(blueprint, { forceFullSave: true });
    const again = deleteSpy.mock.calls.flatMap((call) => call[0] ?? []);
    expect(JSON.stringify(again)).not.toContain("rg-gone");
  });

  it("does not delete a group by id when the blueprint has it again", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, { blueprintHasRuleGroupEdges: [] });
    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);
    service.markRuleGroupsRemoved(blueprintId, ["rg-kept"]);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      ruleGroups: [makeRuleGroup({ id: "rg-kept", name: "Kept group" })],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    await service.save(blueprint, { forceFullSave: true });

    const deleted = deleteSpy.mock.calls.flatMap((call) => call[0] ?? []);
    expect(JSON.stringify(deleted)).not.toContain("rg-kept");
  });

  it("does not delete a group by id after it was marked restored", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, { blueprintHasRuleGroupEdges: [] });
    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);
    service.markRuleGroupsRemoved(blueprintId, ["rg-back"]);
    service.markRuleGroupsRestored(blueprintId, ["rg-back"]);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      ruleGroups: [makeRuleGroup({ id: "rg-kept", name: "Kept group" })],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    await service.save(blueprint, { forceFullSave: true });

    const deleted = deleteSpy.mock.calls.flatMap((call) => call[0] ?? []);
    expect(JSON.stringify(deleted)).not.toContain("rg-back");
  });

  it("pages the blueprint.hasRuleGroup edge list past 1000", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    const base = vi.spyOn(client.instances, "list");
    installDmsListMock(client, {});
    const fallback = base.getMockImplementation();
    base.mockImplementation(async (req) => {
      if (isBlueprintHasRuleGroupEdgeList(req)) {
        return (req as { cursor?: string }).cursor
          ? ({
              items: [blueprintHasRuleGroupEdge("edge-page-2", blueprintId, "rg-removed")],
            } as never)
          : ({
              items: [blueprintHasRuleGroupEdge("edge-kept", blueprintId, "rg-kept")],
              nextCursor: "page-2",
            } as never);
      }
      return fallback?.(req) as never;
    });
    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      ruleGroups: [makeRuleGroup({ id: "rg-kept", name: "Kept group" })],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    await service.save(blueprint, { forceFullSave: true });

    const deleted = deleteSpy.mock.calls.flatMap((call) => call[0] ?? []);
    expect(deleted).toEqual(
      expect.arrayContaining([expect.objectContaining({ externalId: "edge-page-2" })])
    );
  });
});

describe("BlueprintDMSService.list", () => {
  const ownerUserId = "user-owner";
  const otherUserId = "user-other";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("returns all blueprints for superuser regardless of visibility", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      digitalBlueprints: [
        digitalBlueprintNode("bp-public", "Public BP", { visibility: "PUBLIC" }),
        digitalBlueprintNode("bp-private", "Private BP", {
          visibility: "PRIVATE",
          createdBy: { externalId: otherUserId },
        }),
        digitalBlueprintNode("bp-protected-other", "Protected Other", {
          visibility: "PROTECTED",
          createdBy: { externalId: otherUserId },
        }),
      ],
    });
    installRetrieveRouter(client, {
      [ownerUserId]: blueprintUserNode(ownerUserId, "test@example.com"),
      [otherUserId]: blueprintUserNode(otherUserId, "other@example.com"),
    });

    const service = createDmsService(client, { role: "superuser", email: "admin@example.com" });
    const refs = await service.list();

    expect(refs.map((r) => r.externalId).sort()).toEqual(
      ["bp-private", "bp-protected-other", "bp-public"].sort()
    );
  });

  it("filters editor list to accessible blueprints and excludes others' PROTECTED", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      digitalBlueprints: [
        digitalBlueprintNode("bp-public", "Public BP", { visibility: "PUBLIC" }),
        digitalBlueprintNode("bp-own-protected", "My Protected", {
          visibility: "PROTECTED",
          createdBy: { externalId: ownerUserId },
        }),
        digitalBlueprintNode("bp-other-protected", "Other Protected", {
          visibility: "PROTECTED",
          createdBy: { externalId: otherUserId },
        }),
        digitalBlueprintNode("bp-private-other", "Private Other", {
          visibility: "PRIVATE",
          createdBy: { externalId: otherUserId },
        }),
      ],
    });
    installRetrieveRouter(client, {
      [ownerUserId]: blueprintUserNode(ownerUserId, "test@example.com"),
      [otherUserId]: blueprintUserNode(otherUserId, "other@example.com"),
    });

    const service = createDmsService(client, { role: "editor", email: "test@example.com" });
    const refs = await service.list();

    expect(refs.map((r) => r.externalId).sort()).toEqual(["bp-own-protected", "bp-public"].sort());
  });

  it("excludes schema edge nodes from list results", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      digitalBlueprints: [
        digitalBlueprintNode("bp-real", "Real BP", { visibility: "PUBLIC" }),
        digitalBlueprintNode(BLUEPRINT_HAS_RULE_GROUP_EDGE.externalId, "Schema edge"),
      ],
    });

    const service = createDmsService(client);
    const refs = await service.list();

    expect(refs).toHaveLength(1);
    expect(refs[0]?.externalId).toBe("bp-real");
  });
});

describe("BlueprintDMSService.getAccessRights", () => {
  it("returns WRITE for superuser", () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client, { role: "superuser" });
    expect(
      service.getAccessRights(
        makeBlueprintReference({
          externalId: "bp-1",
          name: "Test",
          createdBy: { email: "other@example.com", role: "viewer" },
          accessRights: [],
        })
      )
    ).toBe("WRITE");
  });

  it("returns WRITE for blueprint creator", () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client, { role: "editor", email: "test@example.com" });
    expect(
      service.getAccessRights(
        makeBlueprintReference({
          externalId: "bp-1",
          name: "Test",
          createdBy: { email: "test@example.com", role: "viewer" },
          accessRights: [],
          visibility: "PRIVATE",
        })
      )
    ).toBe("WRITE");
  });

  it("returns explicit access when user has accessRights entry", () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client, { role: "editor", email: "test@example.com" });
    expect(
      service.getAccessRights(
        makeBlueprintReference({
          externalId: "bp-1",
          name: "Test",
          createdBy: {
            email: "owner@example.com",
            uid: "owner-uid",
            cdfUserExternalId: "owner-cdf",
            role: "viewer",
          },
          visibility: "PRIVATE",
          accessRights: [{ email: "test@example.com", access: "READ" }],
        })
      )
    ).toBe("READ");
  });

  it("returns READ for PUBLIC visibility and NONE for PRIVATE without grant", () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client, { role: "editor", email: "test@example.com" });
    const publicRef = makeBlueprintReference({
      externalId: "bp-public",
      name: "Public",
      createdBy: {
        email: "owner@example.com",
        uid: "owner-uid",
        cdfUserExternalId: "owner-cdf",
        role: "viewer",
      },
      visibility: "PUBLIC",
      accessRights: [],
    });
    const privateRef = makeBlueprintReference({
      externalId: "bp-private",
      name: "Private",
      createdBy: {
        email: "owner@example.com",
        uid: "owner-uid",
        cdfUserExternalId: "owner-cdf",
        role: "viewer",
      },
      visibility: "PRIVATE",
      accessRights: [],
    });
    expect(service.getAccessRights(publicRef)).toBe("READ");
    expect(service.getAccessRights(privateRef)).toBe("NONE");
  });
});

describe("BlueprintDMSService.loadCanvasPhase", () => {
  const blueprintId = "bp-canvas-phase";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("returns missing kind when blueprint node is not found", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installRetrieveRouter(client, {});

    const service = createDmsService(client);
    const result = await service.loadCanvasPhase("missing-blueprint");

    expect(result.kind).toBe("missing");
    if (result.kind === "missing") {
      expect(result.definition.externalId).toBe("missing-blueprint");
      expect(result.definition.name).toBe("Untitled Blueprint");
      expect(result.reference.externalId).toBe("missing-blueprint");
    }
  });

  it("returns ok kind with canvas data when blueprint exists", async () => {
    const shapeDmsId = `${blueprintId}_shape_rect-1`;
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      canvasShapes: [canvasShapeNode(shapeDmsId, blueprintId)],
    });
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "Canvas Phase BP"),
    });

    const service = createDmsService(client);
    const result = await service.loadCanvasPhase(blueprintId);

    expect(result.kind).toBe("ok");
    if (result.kind === "ok") {
      expect(result.blueprintProps.externalId).toBe(blueprintId);
      expect(result.shapes).toHaveLength(1);
      const definition = service.buildDefinitionCanvasOnly(result);
      const reference = service.buildReferenceFromCanvasOk(result);
      expect(definition.ruleGroups).toEqual([]);
      expect(definition.ornateShapes).toHaveLength(1);
      expect(reference).toMatchObject({ externalId: blueprintId, name: "Canvas Phase BP" });
    }
  });

  it("opens an emptied canvas as empty, not with the shapes seen earlier in the session", async () => {
    const shapeDmsId = `${blueprintId}_shape_rect-1`;
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    const fixture = { canvasShapes: [canvasShapeNode(shapeDmsId, blueprintId)] };
    installDmsListMock(client, fixture);
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "Canvas Phase BP"),
    });
    const service = createDmsService(client);

    const first = await service.loadCanvasPhase(blueprintId);
    expect(first.kind === "ok" && first.shapes).toHaveLength(1);

    // Everything was deleted and saved.
    fixture.canvasShapes = [];
    const second = await service.loadCanvasPhase(blueprintId);
    expect(second.kind === "ok" && second.shapes).toHaveLength(0);
  });
});

describe("BlueprintDMSService.loadRulesPhase", () => {
  const blueprintId = "bp-rules-phase";
  const ruleGroupId = "rg-test";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("loads rule groups, bundles, and shape assignments", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleGroupEdges: [
        blueprintHasRuleGroupEdge("edge-bp-rg", blueprintId, ruleGroupId),
      ],
      rulesForGroups: [ruleNode("rule-1", ruleGroupId)],
      ruleGroupConfigs: [ruleGroupConfigNode("cfg-1", blueprintId, ruleGroupId)],
    });
    installRetrieveRouter(client, {
      [ruleGroupId]: ruleGroupNode(ruleGroupId, "Test Group"),
    });

    const service = createDmsService(client);
    const blueprintProps = {
      externalId: blueprintId,
      space: BLUEPRINT_SPACE,
      name: "Rules Phase BP",
      lastOpened: "2025-06-01T00:00:00.000Z",
      shapes: [],
    };
    const shapes: never[] = [];

    const result = await service.loadRulesPhase(blueprintProps, shapes);

    expect(result.ruleGroups).toHaveLength(1);
    expect(result.ruleGroups[0]).toMatchObject({ id: ruleGroupId, name: "Test Group" });
    expect(result.ruleBundles).toEqual([]);
    expect(result.shapeRuleGroups).toEqual({});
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
      vi.spyOn(BlueprintDMSService, "fetchGlobalRuleGroupFull").mockResolvedValue(
        makeRuleGroup({ id: ruleGroupId, rules: [] })
      );
      const service = await loadWith([]);
      expect(service.isRuleLoadComplete(blueprintId)).toBe(true);
      await expect(
        service.save(emptiedBlueprint(), { forceFullSave: true })
      ).resolves.toBeDefined();
    });

    it("still skips the save when a group's rules could not be read", async () => {
      vi.spyOn(BlueprintDMSService, "fetchGlobalRuleGroupFull").mockResolvedValue(null);
      const service = await loadWith([]);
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

  it("completes delete when large node batches time out and split succeeds", async () => {
    vi.useFakeTimers();
    try {
      const client = createMockCogniteClient({ project: "test-project" });
      setupPassiveDmsMocks(client);
      const shapeIds = Array.from({ length: 5 }, (_, i) => `${blueprintId}_shape_${i}`);
      installDmsListMock(client, {
        canvasShapeRefsByBlueprint: {
          [blueprintId]: shapeIds.map((id) => ({ space: BLUEPRINT_SPACE, externalId: id })),
        },
      });
      installRetrieveRouter(client, {
        [blueprintId]: deletedBlueprintNode(blueprintId, "Delete Large", {
          shapes: shapeIds.map((id) => ({ space: BLUEPRINT_SPACE, externalId: id })),
        }),
      });

      const deleteSpy = vi.spyOn(client.instances, "delete").mockImplementation(async (items) => {
        if (items && items.length > 2) {
          throw { status: 408, message: "timeout" };
        }
        return {};
      });

      const service = createDmsService(client);
      const p = service.delete(blueprintId);
      await vi.runAllTimersAsync();
      await p;

      const deletedNodes = deleteSpy.mock.calls.flatMap((call) => call[0] ?? []);
      const deletedExternalIds = deletedNodes
        .filter((item) => item && typeof item === "object" && "externalId" in item)
        .map((item) => String((item as { externalId: string }).externalId));

      expect(deletedExternalIds).toContain(blueprintId);
      expect(shapeIds.every((id) => deletedExternalIds.includes(id))).toBe(true);
      expect(deleteSpy.mock.calls.some((call) => (call[0]?.length ?? 0) > 2)).toBe(true);
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("BlueprintDMSService.loadAppConfig (success path)", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  function clientWithSettingsNode(view: ViewReference, props: Record<string, unknown>) {
    const retrieve = vi
      .fn()
      .mockResolvedValue({ items: [cdfNode(APP_SETTINGS_INSTANCE_EXTERNAL_ID, view, props)] });
    const client = createMockCogniteClient({
      project: "my-project",
      instances: { retrieve } as unknown as CogniteClient["instances"],
    });
    return { client, retrieve };
  }

  function sourceOf(retrieve: ReturnType<typeof vi.fn>) {
    return retrieve.mock.calls[0][0].sources[0].source;
  }

  it("reads AppSettings v3, with the field lists, when v3 is deployed", async () => {
    const { client, retrieve } = clientWithSettingsNode(APP_SETTINGS_VIEW_V3, {
      superuserGroupIds: ["group-super"],
      editorGroupIds: ["group-editor"],
      fileInspectorFields: ["name", "mimeType"],
      assetCardFields: ["title"],
    });
    vi.mocked(client.views.retrieve).mockResolvedValue({
      items: [{ ...APP_SETTINGS_VIEW_V3 }],
    } as never);

    const config = await BlueprintDMSService.loadAppConfig(client);

    expect(sourceOf(retrieve)).toMatchObject({ version: "v3" });
    expect(config).not.toBeNull();
    expect(config?.accessControl).toMatchObject({
      superuserGroupIds: ["group-super"],
      editorGroupIds: ["group-editor"],
    });
    expect(config?.fileInspectorFieldsFromDms).toEqual(["name", "mimeType"]);
    expect(config?.assetCardFieldsFromDms).toEqual(["title"]);
  });

  it("reads AppSettings v2 when v3 is not deployed, leaving the field lists to app.json", async () => {
    const { client, retrieve } = clientWithSettingsNode(APP_SETTINGS_VIEW, {
      superuserGroupIds: ["group-super"],
      editorGroupIds: [],
    });

    const config = await BlueprintDMSService.loadAppConfig(client);

    expect(sourceOf(retrieve)).toMatchObject({ externalId: "AppSettings", version: "v2" });
    expect(config?.accessControl.superuserGroupIds).toEqual(["group-super"]);
    expect(config?.fileInspectorFieldsFromDms).toBeUndefined();
    expect(config?.assetCardFieldsFromDms).toBeUndefined();
  });
});

describe("BlueprintDMSService.touchLastOpened", () => {
  it("is a no-op (homepage uses optimistic cache only)", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);

    await service.touchLastOpened("bp-touch");

    expect(upsert).not.toHaveBeenCalled();
  });
});

describe("BlueprintDMSService.listGlobalImportableRuleGroups", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("returns global rule groups from DMS", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      globalRuleGroups: [
        cdfNode("rg-global-1", BLUEPRINT_RULE_GROUP_VIEW, {
          name: "Global Group",
          isGlobal: true,
        }),
      ],
    });

    const service = createDmsService(client);
    const groups = await service.listGlobalImportableRuleGroups("bp-1", []);

    expect(groups).toHaveLength(1);
    expect(groups[0]).toMatchObject({ id: "rg-global-1", name: "Global Group" });
  });
});

describe("BlueprintDMSService.saveBlueprintComment", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("throws when user has no access to blueprint", async () => {
    const blueprintId = "bp-no-access";
    const otherUserId = "user-other";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "Private", {
        visibility: "PRIVATE",
        createdBy: { externalId: otherUserId },
      }),
      [otherUserId]: blueprintUserNode(otherUserId, "other@example.com"),
    });

    const service = createDmsService(client, { role: "editor", email: "test@example.com" });

    await expect(
      service.saveBlueprintComment({
        blueprintExternalId: blueprintId,
        shapeId: null,
        parentCommentExternalId: null,
        text: "Hello",
        authorEmail: "test@example.com",
        mentionedEmails: [],
      })
    ).rejects.toThrow(/do not have access to comment/);
  });

  it("upserts a comment when user has access", async () => {
    const blueprintId = "bp-comment";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "Public", { visibility: "PUBLIC" }),
    });

    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client, { role: "editor", email: "test@example.com" });

    const commentId = await service.saveBlueprintComment({
      blueprintExternalId: blueprintId,
      shapeId: "shape-1",
      parentCommentExternalId: null,
      text: "A comment",
      authorEmail: "test@example.com",
      mentionedEmails: ["other@example.com"],
    });

    expect(commentId).toMatch(/^comment-/);
    expect(upsert).toHaveBeenCalled();
    const upsertedItems = upsert.mock.calls.flatMap((call) => call[0]?.items ?? []);
    expect(
      upsertedItems.some(
        (item) =>
          item.instanceType === "node" &&
          item.externalId === commentId &&
          item.sources?.[0]?.properties?.text === "A comment"
      )
    ).toBe(true);
  });

  it("viewer can comment on a PUBLIC blueprint", async () => {
    const blueprintId = "bp-public-viewer";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "Public", { visibility: "PUBLIC" }),
    });

    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client, { role: "viewer", email: "viewer@example.com" });

    const commentId = await service.saveBlueprintComment({
      blueprintExternalId: blueprintId,
      shapeId: null,
      parentCommentExternalId: null,
      text: "Viewer comment",
      authorEmail: "viewer@example.com",
      mentionedEmails: [],
    });

    expect(commentId).toMatch(/^comment-/);
    expect(upsert).toHaveBeenCalled();
  });

  it("viewer can comment when shared with READ access", async () => {
    const blueprintId = "bp-shared-read";
    const ownerUserId = "user-owner";
    const viewerUserId = "user-viewer";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "Private Shared", {
        visibility: "PRIVATE",
        createdBy: { externalId: ownerUserId },
        accessRights: [{ space: BLUEPRINT_SPACE, externalId: "ar-read-1" }],
      }),
      [ownerUserId]: blueprintUserNode(ownerUserId, "owner@example.com"),
      [viewerUserId]: blueprintUserNode(viewerUserId, "viewer@example.com"),
      "ar-read-1": accessRightNode("ar-read-1", viewerUserId, "READ"),
    });

    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client, { role: "viewer", email: "viewer@example.com" });

    const commentId = await service.saveBlueprintComment({
      blueprintExternalId: blueprintId,
      shapeId: null,
      parentCommentExternalId: null,
      text: "Shared viewer comment",
      authorEmail: "viewer@example.com",
      mentionedEmails: [],
    });

    expect(commentId).toMatch(/^comment-/);
    expect(upsert).toHaveBeenCalled();
  });
});

describe("BlueprintDMSService.resolveBlueprintCommentRoot", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("upserts resolved=true on the comment root", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);

    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);

    await service.resolveBlueprintCommentRoot("comment-root-1");

    expect(upsert).toHaveBeenCalledWith(
      expect.objectContaining({
        replace: false,
        items: [
          expect.objectContaining({
            externalId: "comment-root-1",
            sources: [
              expect.objectContaining({
                properties: { resolved: true },
              }),
            ],
          }),
        ],
      })
    );
  });
});

describe("BlueprintDMSService.loadCommentsForShape", () => {
  const blueprintId = "bp-comments";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("returns blueprint-level comments when shapeId is null", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintComments: [
        blueprintCommentNode("comment-bp-1", blueprintId, {
          text: "Blueprint level",
          createdAt: "2025-06-01T10:00:00.000Z",
        }),
      ],
    });

    const service = createDmsService(client);
    const comments = await service.loadCommentsForShape(blueprintId, null);

    expect(comments).toHaveLength(1);
    expect(comments[0]).toMatchObject({
      externalId: "comment-bp-1",
      text: "Blueprint level",
      shapeId: null,
    });
  });

  it("returns shape-scoped comments sorted by createdAt", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintComments: [
        blueprintCommentNode("comment-shape-2", blueprintId, {
          shapeId: "shape-1",
          text: "Later",
          createdAt: "2025-06-02T10:00:00.000Z",
        }),
        blueprintCommentNode("comment-shape-1", blueprintId, {
          shapeId: "shape-1",
          text: "Earlier",
          createdAt: "2025-06-01T10:00:00.000Z",
        }),
      ],
    });

    const service = createDmsService(client);
    const comments = await service.loadCommentsForShape(blueprintId, "shape-1");

    expect(comments.map((c) => c.externalId)).toEqual(["comment-shape-1", "comment-shape-2"]);
  });
});

describe("BlueprintDMSService.loadNonResolvedRootCommentsForBlueprint", () => {
  const blueprintId = "bp-unresolved";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("returns only non-resolved root comments capped per shape", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintComments: [
        blueprintCommentNode("root-open", blueprintId, {
          shapeId: "shape-a",
          text: "Open root",
          resolved: false,
          createdAt: "2025-06-01T10:00:00.000Z",
        }),
        blueprintCommentNode("root-resolved", blueprintId, {
          shapeId: "shape-a",
          text: "Resolved root",
          resolved: true,
          createdAt: "2025-06-01T09:00:00.000Z",
        }),
        blueprintCommentNode("reply-open", blueprintId, {
          shapeId: "shape-a",
          parentCommentExternalId: "root-open",
          text: "Reply",
          resolved: false,
          createdAt: "2025-06-01T11:00:00.000Z",
        }),
        blueprintCommentNode("bp-root", blueprintId, {
          text: "Blueprint root",
          resolved: false,
          createdAt: "2025-06-01T12:00:00.000Z",
        }),
      ],
    });

    const service = createDmsService(client);
    const comments = await service.loadNonResolvedRootCommentsForBlueprint(blueprintId);

    expect(comments.map((c) => c.externalId).sort()).toEqual(["bp-root", "root-open"].sort());
    expect(comments.find((c) => c.externalId === "bp-root")?.shapeId).toBeNull();
  });
});

describe("BlueprintDMSService.listGlobalImportableRuleBundles", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("returns global bundles excluding already linked ids", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      globalRuleBundles: [
        ruleBundleNode("bundle-linked", "Linked bundle"),
        ruleBundleNode("bundle-free", "Free bundle", { description: "Import me" }),
      ],
    });

    const service = createDmsService(client);
    const bundles = await service.listGlobalImportableRuleBundles("bp-1", ["bundle-linked"]);

    expect(bundles).toEqual([{ id: "bundle-free", name: "Free bundle", description: "Import me" }]);
  });

  it("returns empty list when DMS list fails", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockRejectedValue(new Error("dms down"));
    vi.spyOn(client.instances, "upsert").mockResolvedValue({ items: [] } as never);

    const service = createDmsService(client);
    const bundles = await service.listGlobalImportableRuleBundles("bp-1", []);

    expect(bundles).toEqual([]);
  });
});

describe("BlueprintDMSService.listGlobalImportableRuleBundlesWithGroupIds", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("maps bundle.hasRuleGroup edges to ruleGroupIds", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      globalRuleBundles: [ruleBundleNode("bundle-1", "Pressure bundle")],
      bundleHasRuleGroupEdges: [
        bundleHasRuleGroupEdge("edge-b-rg-1", "bundle-1", "rg-member-1"),
        bundleHasRuleGroupEdge("edge-b-rg-2", "bundle-1", "rg-member-2"),
      ],
    });

    const service = createDmsService(client);
    const bundles = await service.listGlobalImportableRuleBundlesWithGroupIds("bp-1", []);

    expect(bundles).toEqual([
      {
        id: "bundle-1",
        name: "Pressure bundle",
        ruleGroupIds: ["rg-member-1", "rg-member-2"],
      },
    ]);
  });
});

describe("BlueprintDMSService.importRuleGroupToBlueprint", () => {
  const blueprintId = "bp-import-rg";
  const existingGroupId = "rg-existing";
  const importedGroupId = "rg-import";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  function importableClient() {
    const outputId = `${importedGroupId}_rule_output`;
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleGroupEdges: [],
      rulesForGroups: [
        ruleNodeWithTypedOutput("rule-import", importedGroupId, outputId, { fill: "#00ff00" }),
      ],
    });
    installRetrieveRouter(client, {
      [importedGroupId]: ruleGroupNode(importedGroupId, "Imported group", { isGlobal: true }),
      [outputId]: ruleOutputNode(outputId, "#00ff00"),
    });
    return client;
  }
  const staleBlueprint = () =>
    makeBlueprintDefinition({
      externalId: blueprintId,
      ruleGroups: [makeRuleGroup({ id: existingGroupId, name: "Existing group" })],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

  it("re-importing a group removed earlier clears the removal, so a save keeps its edge and config", async () => {
    const client = importableClient();
    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);
    service.markRuleGroupsRemoved(blueprintId, [importedGroupId]);

    await service.importRuleGroupToBlueprint(blueprintId, importedGroupId, 1, []);
    await service.save(staleBlueprint(), { forceFullSave: true });

    const deleted = deleteSpy.mock.calls.flatMap((call) => call[0] ?? []);
    const linkIds = deleted.map((item) => (item as { externalId?: string }).externalId ?? "");
    expect(linkIds.filter((id) => id.endsWith(`_${importedGroupId}`))).toEqual([]);
  });

  it("waits for a save already running, so its delete cannot remove the freshly written edge", async () => {
    const client = importableClient();
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const deleteSpy = vi.spyOn(client.instances, "delete").mockImplementation((async () => {
      await gate;
      return { items: [] };
    }) as never);
    const upsertSpy = vi.spyOn(client.instances, "upsert");
    const membershipWrites = () =>
      upsertSpy.mock.calls
        .flatMap((call) => (call[0] as { items?: Array<{ externalId?: string }> }).items ?? [])
        .filter((item) => item.externalId?.includes(`hasRuleGroup_${importedGroupId}`)).length;
    const service = createDmsService(client);
    service.markRuleGroupsRemoved(blueprintId, [importedGroupId]);

    const saving = service.save(staleBlueprint(), { forceFullSave: true });
    await vi.waitFor(() => expect(deleteSpy).toHaveBeenCalled());
    const importing = service.importRuleGroupToBlueprint(blueprintId, importedGroupId, 1, []);
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(membershipWrites()).toBe(0);

    release();
    await saving;
    await importing;
    expect(membershipWrites()).toBeGreaterThan(0);
  });

  it("links a global rule group and merges it into loaded groups", async () => {
    const outputId = `${importedGroupId}_rule_output`;
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleGroupEdges: [
        blueprintHasRuleGroupEdge("edge-existing", blueprintId, existingGroupId),
        blueprintHasRuleGroupEdge("edge-import", blueprintId, importedGroupId),
      ],
      rulesForGroups: [
        ruleNodeWithTypedOutput("rule-import", importedGroupId, outputId, { fill: "#00ff00" }),
      ],
      ruleGroupConfigs: [
        ruleGroupConfigNode("cfg-existing", blueprintId, existingGroupId),
        ruleGroupConfigNode("cfg-import", blueprintId, importedGroupId),
      ],
    });
    installRetrieveRouter(client, {
      [existingGroupId]: ruleGroupNode(existingGroupId, "Existing group"),
      [importedGroupId]: ruleGroupNode(importedGroupId, "Imported group", { isGlobal: true }),
      [outputId]: ruleOutputNode(outputId, "#00ff00"),
    });

    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);
    const groups = await service.importRuleGroupToBlueprint(blueprintId, importedGroupId, 2);

    expect(upsert).toHaveBeenCalled();
    expect(groups.map((g) => g.id).sort()).toEqual([existingGroupId, importedGroupId].sort());
    const imported = groups.find((g) => g.id === importedGroupId);
    expect(imported).toMatchObject({
      name: "Imported group",
      isGlobal: true,
    });
    expect(imported?.rules).toHaveLength(1);
    expect(imported?.rules?.[0]?.id).toBe("rule-import");
  });

  it("skips the full-graph reload when existingGroups is provided (fast path)", async () => {
    const outputId = `${importedGroupId}_rule_output`;
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      rulesForGroups: [
        ruleNodeWithTypedOutput("rule-import", importedGroupId, outputId, { fill: "#00ff00" }),
      ],
    });
    installRetrieveRouter(client, {
      [importedGroupId]: ruleGroupNode(importedGroupId, "Imported group", { isGlobal: true }),
      [outputId]: ruleOutputNode(outputId, "#00ff00"),
    });

    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);
    const reloadSpy = vi.spyOn(
      service as unknown as { loadRuleGroupsFromNewGraph: (...args: unknown[]) => unknown },
      "loadRuleGroupsFromNewGraph"
    );

    const existingGroups: RuleGroup[] = [
      { id: existingGroupId, name: "Existing group", rules: [] },
    ];
    const groups = await service.importRuleGroupToBlueprint(
      blueprintId,
      importedGroupId,
      2,
      existingGroups
    );

    expect(upsert).toHaveBeenCalled();
    // Fast path: the caller's in-memory groups are reused, so the O(N linked groups) reload
    // must never run.
    expect(reloadSpy).not.toHaveBeenCalled();
    expect(groups.map((g) => g.id).sort()).toEqual([existingGroupId, importedGroupId].sort());
    const imported = groups.find((g) => g.id === importedGroupId);
    expect(imported?.rules).toHaveLength(1);
  });
});

describe("BlueprintDMSService.importRuleBundleToBlueprint", () => {
  const blueprintId = "bp-import-bundle";
  const bundleId = "bundle-import";
  const memberGroupId = "rg-bundle-member";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("links bundle members and returns hydrated groups and bundles", async () => {
    const outputId = `${memberGroupId}_rule_output`;
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleGroupEdges: [
        blueprintHasRuleGroupEdge("edge-member", blueprintId, memberGroupId),
      ],
      blueprintHasRuleBundleEdges: [
        blueprintHasRuleBundleEdge("edge-bp-bundle", blueprintId, bundleId),
      ],
      bundleHasRuleGroupEdges: [
        bundleHasRuleGroupEdge("edge-bundle-member", bundleId, memberGroupId),
      ],
      rulesForGroups: [
        ruleNodeWithTypedOutput("rule-member", memberGroupId, outputId, { fill: "#0000ff" }),
      ],
      ruleGroupConfigs: [ruleGroupConfigNode("cfg-member", blueprintId, memberGroupId)],
      globalRuleBundles: [
        ruleBundleNode(bundleId, "Imported bundle", { description: "Bundle desc" }),
      ],
    });
    installRetrieveRouter(client, {
      [memberGroupId]: ruleGroupNode(memberGroupId, "Bundle member group"),
      [bundleId]: ruleBundleNode(bundleId, "Imported bundle", { description: "Bundle desc" }),
      [outputId]: ruleOutputNode(outputId, "#0000ff"),
    });

    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);
    const result = await service.importRuleBundleToBlueprint(blueprintId, bundleId, [], 1, [
      memberGroupId,
    ]);

    expect(upsert).toHaveBeenCalled();
    expect(result.ruleGroups.map((g) => g.id)).toContain(memberGroupId);
    expect(result.ruleGroups.find((g) => g.id === memberGroupId)?.enabled).toBe(false);
    expect(result.ruleBundles).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          id: bundleId,
          name: "Imported bundle",
          ruleGroupIds: [memberGroupId],
          enabled: false,
        }),
      ])
    );
  });

  it("resolves bundle member groups from DMS edges when knownMemberGroupIds omitted", async () => {
    const blueprintId = "bp-import-edge-lookup";
    const bundleId = "bundle-edge-lookup";
    const memberGroupId = "rg-edge-member";
    const outputId = `${memberGroupId}_rule_output`;
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleGroupEdges: [
        blueprintHasRuleGroupEdge("edge-member", blueprintId, memberGroupId),
      ],
      blueprintHasRuleBundleEdges: [
        blueprintHasRuleBundleEdge("edge-bp-bundle", blueprintId, bundleId),
      ],
      bundleHasRuleGroupEdges: [
        bundleHasRuleGroupEdge("edge-bundle-member", bundleId, memberGroupId),
      ],
      rulesForGroups: [
        ruleNodeWithTypedOutput("rule-member", memberGroupId, outputId, { fill: "#0000ff" }),
      ],
      ruleGroupConfigs: [ruleGroupConfigNode("cfg-member", blueprintId, memberGroupId)],
      globalRuleBundles: [ruleBundleNode(bundleId, "Edge lookup bundle")],
    });
    installRetrieveRouter(client, {
      [memberGroupId]: ruleGroupNode(memberGroupId, "Edge member group"),
      [bundleId]: ruleBundleNode(bundleId, "Edge lookup bundle"),
      [outputId]: ruleOutputNode(outputId, "#0000ff"),
    });

    const service = createDmsService(client);
    const result = await service.importRuleBundleToBlueprint(blueprintId, bundleId, [], 1);

    expect(result.ruleGroups.map((g) => g.id)).toContain(memberGroupId);
    expect(result.ruleBundles.some((b) => b.id === bundleId)).toBe(true);
  });

  it("skips the full-graph reload when existingGroups is provided (fast path)", async () => {
    const blueprintId = "bp-import-bundle-fast";
    const bundleId = "bundle-import-fast";
    const memberGroupId = "rg-bundle-member-fast";
    const existingGroupId = "rg-existing-fast";
    const outputId = `${memberGroupId}_rule_output`;
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleBundleEdges: [
        blueprintHasRuleBundleEdge("edge-bp-bundle", blueprintId, bundleId),
      ],
      bundleHasRuleGroupEdges: [
        bundleHasRuleGroupEdge("edge-bundle-member", bundleId, memberGroupId),
      ],
      rulesForGroups: [
        ruleNodeWithTypedOutput("rule-member", memberGroupId, outputId, { fill: "#0000ff" }),
      ],
      globalRuleBundles: [ruleBundleNode(bundleId, "Fast-path bundle")],
    });
    installRetrieveRouter(client, {
      [memberGroupId]: ruleGroupNode(memberGroupId, "Fast-path member group"),
      [bundleId]: ruleBundleNode(bundleId, "Fast-path bundle"),
      [outputId]: ruleOutputNode(outputId, "#0000ff"),
    });

    const service = createDmsService(client);
    const reloadSpy = vi.spyOn(
      service as unknown as { loadRuleGroupsFromNewGraph: (...args: unknown[]) => unknown },
      "loadRuleGroupsFromNewGraph"
    );

    const existingGroups: RuleGroup[] = [
      { id: existingGroupId, name: "Existing group", rules: [] },
    ];
    const result = await service.importRuleBundleToBlueprint(
      blueprintId,
      bundleId,
      [],
      1,
      [memberGroupId],
      existingGroups
    );

    // Fast path: the caller's in-memory groups are reused, so the expensive O(N linked groups)
    // *base* reload (a call with no forceGroupRefs) must never run. loadRuleGroupsFromNewGraph is
    // still expected to be called once for the batched *member*-group fetch (with forceGroupRefs
    // set to the new member ids only) — that's the replacement for the old per-group
    // fetchGlobalRuleGroupFull fan-out, not the O(N) base reload this test guards against.
    const baseReloadCalls = reloadSpy.mock.calls.filter((call) => {
      const opts = call[1] as { forceGroupRefs?: unknown } | undefined;
      return !opts?.forceGroupRefs;
    });
    expect(baseReloadCalls).toHaveLength(0);
    expect(reloadSpy).toHaveBeenCalledWith(blueprintId, {
      forceGroupRefs: [{ space: expect.any(String), externalId: memberGroupId }],
    });
    expect(result.ruleGroups.map((g) => g.id).sort()).toEqual(
      [existingGroupId, memberGroupId].sort()
    );
    expect(result.ruleBundles.some((b) => b.id === bundleId)).toBe(true);
  });

  it("batches membership writes into a bounded number of upsert calls regardless of member count (perf regression guard)", async () => {
    const blueprintId = "bp-import-bundle-batch";
    const bundleId = "bundle-import-batch";
    const memberGroupIds = ["rg-batch-1", "rg-batch-2", "rg-batch-3", "rg-batch-4", "rg-batch-5"];
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleBundleEdges: [
        blueprintHasRuleBundleEdge("edge-bp-bundle", blueprintId, bundleId),
      ],
      bundleHasRuleGroupEdges: memberGroupIds.map((gid, i) =>
        bundleHasRuleGroupEdge(`edge-bundle-member-${i}`, bundleId, gid)
      ),
      globalRuleBundles: [ruleBundleNode(bundleId, "Batch-path bundle")],
    });
    installRetrieveRouter(client, {
      [bundleId]: ruleBundleNode(bundleId, "Batch-path bundle"),
    });

    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);
    const existingGroups: RuleGroup[] = [];

    const result = await service.importRuleBundleToBlueprint(
      blueprintId,
      bundleId,
      [],
      1,
      memberGroupIds,
      existingGroups
    );

    // Regression guard: importing N new member groups must NOT cost N serial membership-write
    // round-trips (the old `runWithPool(toWrite, 1, ...)` loop measured at ~0.6-0.7s/group, i.e.
    // ~30s for a 48-member bundle). It must be one batched upsert for all group memberships
    // (upsertRuleGroupBlueprintMembershipBatch) plus one for the bundle membership, regardless
    // of N (as long as N stays under the 1000-item chunk size).
    expect(upsert).toHaveBeenCalledTimes(2);
    expect(result.ruleGroups.map((g) => g.id).sort()).toEqual([...memberGroupIds].sort());
  });

  it("batches the fetch phase across all member groups instead of ~4 DMS calls per group (perf regression guard)", async () => {
    const blueprintId = "bp-import-bundle-fetch-batch";
    const bundleId = "bundle-import-fetch-batch";
    const memberGroupIds = ["rg-fb-1", "rg-fb-2", "rg-fb-3", "rg-fb-4", "rg-fb-5", "rg-fb-6"];
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleBundleEdges: [
        blueprintHasRuleBundleEdge("edge-bp-bundle", blueprintId, bundleId),
      ],
      bundleHasRuleGroupEdges: memberGroupIds.map((gid, i) =>
        bundleHasRuleGroupEdge(`edge-bundle-member-${i}`, bundleId, gid)
      ),
      // Every member group has exactly one rule with a typed output, so the fetch phase must
      // retrieve rule-group nodes, rule outputs, and (since typed rules exist) rule bindings.
      rulesForGroups: memberGroupIds.map((gid) =>
        ruleNodeWithTypedOutput(`rule-${gid}`, gid, `${gid}_output`, { fill: "#00ff00" })
      ),
      globalRuleBundles: [ruleBundleNode(bundleId, "Fetch-batch bundle")],
    });
    installRetrieveRouter(client, {
      [bundleId]: ruleBundleNode(bundleId, "Fetch-batch bundle"),
      ...Object.fromEntries(memberGroupIds.map((gid) => [gid, ruleGroupNode(gid, `Group ${gid}`)])),
      ...Object.fromEntries(
        memberGroupIds.map((gid) => [`${gid}_output`, ruleOutputNode(`${gid}_output`, "#00ff00")])
      ),
    });

    const retrieve = vi.spyOn(client.instances, "retrieve");
    const service = createDmsService(client);

    const result = await service.importRuleBundleToBlueprint(
      blueprintId,
      bundleId,
      [],
      1,
      memberGroupIds,
      []
    );

    // Regression guard: the fetch phase used to call fetchGlobalRuleGroupFull once per member
    // group (~4 DMS leaf calls/group: rule list, group-node retrieve, output retrieve, binding
    // list — 3N+1 leaf calls total for N groups, throttled through the shared 3-way DMS
    // semaphore). The group-node retrieve and the output retrieve must now each be batched into
    // a single `instances.retrieve` call covering all member groups at once, regardless of N.
    const retrieveCallsByView = retrieve.mock.calls.reduce<Record<string, number>>((acc, call) => {
      const viewId = (call[0] as { sources?: Array<{ source?: { externalId?: string } }> })
        .sources?.[0]?.source?.externalId;
      if (viewId) acc[viewId] = (acc[viewId] ?? 0) + 1;
      return acc;
    }, {});
    expect(retrieveCallsByView[BLUEPRINT_RULE_GROUP_VIEW.externalId]).toBe(1);
    expect(retrieveCallsByView[BLUEPRINT_RULE_OUTPUT_VIEW.externalId]).toBe(1);
    expect(result.ruleGroups.map((g) => g.id).sort()).toEqual([...memberGroupIds].sort());
    result.ruleGroups.forEach((g) => {
      if (memberGroupIds.includes(g.id)) {
        expect(g.rules).toHaveLength(1);
      }
    });
  });

  it("recovers a member group missing from the batched fetch via the forceGroupRefs fallback (correctness guard)", async () => {
    const blueprintId = "bp-import-bundle-missing";
    const bundleId = "bundle-import-missing";
    const memberGroupIds = ["rg-present", "rg-missing-from-batch"];
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleBundleEdges: [
        blueprintHasRuleBundleEdge("edge-bp-bundle", blueprintId, bundleId),
      ],
      bundleHasRuleGroupEdges: memberGroupIds.map((gid, i) =>
        bundleHasRuleGroupEdge(`edge-bundle-member-${i}`, bundleId, gid)
      ),
      globalRuleBundles: [ruleBundleNode(bundleId, "Missing-group bundle")],
    });
    installRetrieveRouter(client, {
      [bundleId]: ruleBundleNode(bundleId, "Missing-group bundle"),
    });

    const service = createDmsService(client);
    const presentGroup: RuleGroup = { id: "rg-present", name: "Present", rules: [] };
    const recoveredGroup: RuleGroup = { id: "rg-missing-from-batch", name: "Recovered", rules: [] };

    // Simulate the batched member-group fetch coming back without one of the requested groups
    // (e.g. a transient retrieve mismatch), and verify the importer's own fallback — a second,
    // narrower forceGroupRefs call limited to just the missing id(s) — recovers it rather than
    // silently dropping it from the imported bundle (this is the fix for the index-alignment ->
    // id-keyed Map lookup change in importRuleBundleToBlueprint's merge logic).
    const reloadSpy = vi
      .spyOn(
        service as unknown as {
          loadRuleGroupsFromNewGraph: (...args: unknown[]) => Promise<RuleGroup[]>;
        },
        "loadRuleGroupsFromNewGraph"
      )
      .mockImplementation(async (...args: unknown[]) => {
        const opts = args[1] as { forceGroupRefs?: { externalId: string }[] } | undefined;
        const refs = opts?.forceGroupRefs;
        if (!refs) return []; // base reload (existingGroups=[] still triggers this call)
        if (refs.length === memberGroupIds.length) {
          // Primary batched call: simulate one member group missing from the result.
          return [presentGroup];
        }
        // Narrower fallback call for just the missing id(s): recover it here.
        return refs.map((r) =>
          r.externalId === recoveredGroup.id ? recoveredGroup : presentGroup
        );
      });

    const result = await service.importRuleBundleToBlueprint(
      blueprintId,
      bundleId,
      [],
      1,
      memberGroupIds,
      []
    );

    expect(reloadSpy).toHaveBeenCalledWith(blueprintId, {
      forceGroupRefs: [{ space: expect.any(String), externalId: recoveredGroup.id }],
    });
    expect(result.ruleGroups.map((g) => g.id).sort()).toEqual([...memberGroupIds].sort());
  });
});

describe("BlueprintDMSService static global rule group helpers", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("saveGlobalRuleGroup upserts group, rules, outputs, and deletes orphan rules", async () => {
    const group = makeRuleGroup({
      id: "rg-global-save",
      name: "Global save group",
      rules: [
        makeRule({
          id: "rule-kept",
          expression: "pressure > 100",
          output: { fill: "#ff0000", stroke: "#000000" },
          propertyBinding: [
            {
              space: "sp_dm",
              view: "Asset",
              version: "v1",
              property: "pressure",
              extractor: "value",
            },
          ],
        }),
      ],
    });

    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockResolvedValue({
      items: [cdfNode("rule-orphan", BLUEPRINT_RULE_VIEW, { ruleGroup: { externalId: group.id } })],
    } as never);
    const upsert = vi.spyOn(client.instances, "upsert").mockResolvedValue({ items: [] } as never);
    const del = vi.spyOn(client.instances, "delete").mockResolvedValue({} as never);

    await BlueprintDMSService.saveGlobalRuleGroup(client, group);

    expect(upsert).toHaveBeenCalled();
    const upsertedIds = upsert.mock.calls
      .flatMap((call) => call[0]?.items ?? [])
      .map((item) => item.externalId);
    expect(upsertedIds).toEqual(
      expect.arrayContaining(["rg-global-save", "rule-kept", "rule-kept_output"])
    );
    expect(del).toHaveBeenCalled();
  });

  it("deleteGlobalRuleGroup deletes group and all rule nodes from DMS", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockResolvedValue({
      items: [cdfNode("rule-dms-1", BLUEPRINT_RULE_VIEW, { ruleGroup: { externalId: "rg-del" } })],
    } as never);
    const del = vi.spyOn(client.instances, "delete").mockResolvedValue({} as never);

    await BlueprintDMSService.deleteGlobalRuleGroup(client, "rg-del", ["rule-caller-1"]);

    const deletedIds = del.mock.calls
      .flatMap((call) => call[0] ?? [])
      .map((item) => (item as { externalId: string }).externalId);
    expect(deletedIds).toEqual(expect.arrayContaining(["rg-del", "rule-dms-1", "rule-caller-1"]));
  });

  it("fetchGlobalRuleGroupFull returns group with typed rule outputs", async () => {
    const groupId = "rg-fetch-full";
    const outputId = "rule-full_output";
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      if (listViewExternalId(req) === BLUEPRINT_RULE_VIEW.externalId) {
        return {
          items: [ruleNodeWithTypedOutput("rule-full", groupId, outputId, { fill: "#abcdef" })],
        } as never;
      }
      return { items: [] } as never;
    });
    vi.spyOn(client.instances, "retrieve").mockResolvedValue({
      items: [
        ruleGroupNode(groupId, "Fetched group", { isGlobal: true }),
        ruleOutputNode(outputId, "#abcdef"),
      ],
    } as never);

    const group = await BlueprintDMSService.fetchGlobalRuleGroupFull(client, groupId);

    expect(group).toMatchObject({
      id: groupId,
      name: "Fetched group",
      isGlobal: true,
    });
    expect(group?.rules?.[0]).toMatchObject({
      id: "rule-full",
      expression: "value > 10",
      output: { fill: "#abcdef" },
    });
  });

  it("fetchGlobalRuleGroupFull returns null when rule list fails", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockRejectedValue(new Error("list failed"));

    await expect(
      BlueprintDMSService.fetchGlobalRuleGroupFull(client, "rg-missing")
    ).resolves.toBeNull();
  });
});

describe("BlueprintDMSService.ensureBlueprintUser", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("returns existing user external id without upserting", async () => {
    const user = {
      email: "Existing@Example.com",
      uid: "uid-1",
      cdfUserExternalId: "cdf-1",
      role: "editor" as const,
    };
    const expectedId = getBlueprintUserExternalId(user);
    const retrieve = vi.fn().mockResolvedValue({
      items: [blueprintUserNode(expectedId, user.email)],
    });
    const upsert = vi.fn();
    const client = createMockCogniteClient({
      project: "test-project",
      instances: { retrieve, upsert } as unknown as CogniteClient["instances"],
    });

    const externalId = await BlueprintDMSService.ensureBlueprintUser(client, user);

    expect(externalId).toBe(expectedId);
    expect(upsert).not.toHaveBeenCalled();
  });

  it("creates BlueprintUser node when missing", async () => {
    const user: User = {
      email: "new.user@example.com",
      uid: "uid-new",
      cdfUserExternalId: "cdf-new",
      role: "editor",
    };
    const expectedId = getBlueprintUserExternalId(user);
    const retrieve = vi.fn().mockResolvedValue({ items: [] });
    const upsert = vi.fn().mockResolvedValue({ items: [] });
    const client = createMockCogniteClient({
      project: "test-project",
      instances: { retrieve, upsert } as unknown as CogniteClient["instances"],
    });

    const externalId = await BlueprintDMSService.ensureBlueprintUser(client, user);

    expect(externalId).toBe(expectedId);
    expect(upsert).toHaveBeenCalledWith(
      expect.objectContaining({
        items: [
          expect.objectContaining({
            externalId: expectedId,
            sources: [
              expect.objectContaining({
                properties: { email: user.email },
              }),
            ],
          }),
        ],
      })
    );
  });
});

describe("BlueprintDMSService.backfillCanvasShapeTier1FilterFields", () => {
  const viewKey = `${CANVAS_SHAPE_VIEW.externalId}/${CANVAS_SHAPE_VIEW.version}`;

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("delegates to tier1 backfill and upserts shapes needing fields", async () => {
    const list = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "shape-needs-backfill",
          space: BLUEPRINT_SPACE,
          instanceType: "node",
          properties: {
            [BLUEPRINT_SPACE]: {
              [viewKey]: {
                shapeType: "RECT",
                shapeConfig: { attrs: { coreAssetExternalId: "asset-1", name: "Pump" } },
              },
            },
          },
        },
      ],
    });
    const upsert = vi.fn().mockResolvedValue({ items: [] });
    const client = createMockCogniteClient({
      project: "test-project",
      instances: { list, upsert } as unknown as CogniteClient["instances"],
    });

    const service = createDmsService(client);
    const result = await service.backfillCanvasShapeTier1FilterFields("bp-backfill");

    expect(result).toEqual({
      scanned: 1,
      updated: 1,
      skipped: 0,
      dryRun: false,
    });
    expect(upsert).toHaveBeenCalledTimes(1);
  });

  it("supports dryRun without upserting", async () => {
    const list = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "shape-needs-backfill",
          space: BLUEPRINT_SPACE,
          instanceType: "node",
          properties: {
            [BLUEPRINT_SPACE]: {
              [viewKey]: {
                shapeType: "RECT",
                shapeConfig: { attrs: { coreAssetExternalId: "asset-1", name: "Pump" } },
              },
            },
          },
        },
      ],
    });
    const upsert = vi.fn();
    const client = createMockCogniteClient({
      project: "test-project",
      instances: { list, upsert } as unknown as CogniteClient["instances"],
    });

    const service = createDmsService(client);
    const result = await service.backfillCanvasShapeTier1FilterFields("bp-dry", { dryRun: true });

    expect(result.dryRun).toBe(true);
    expect(result.updated).toBe(1);
    expect(upsert).not.toHaveBeenCalled();
  });
});

describe("BlueprintDMSService.listGlobalImportableRuleGroups (filters)", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("excludes already linked global rule groups", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      globalRuleGroups: [
        cdfNode("rg-linked", BLUEPRINT_RULE_GROUP_VIEW, { name: "Linked", isGlobal: true }),
        cdfNode("rg-free", BLUEPRINT_RULE_GROUP_VIEW, {
          name: "Free",
          isGlobal: true,
          tags: ["pressure"],
        }),
      ],
    });

    const service = createDmsService(client);
    const groups = await service.listGlobalImportableRuleGroups("bp-1", ["rg-linked"]);

    expect(groups).toEqual([{ id: "rg-free", name: "Free", tags: ["pressure"] }]);
  });
});

describe("BlueprintDMSService.saveAppConfig", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("upserts AppSettings v2 with access control and data model triplets, never the field lists", async () => {
    const dataModel: AppSettings = {
      Asset: { space: "sp_dm", externalId: "Asset", version: "v1" },
      "Time Series": { space: "sp_dm", externalId: "TimeSeries", version: "v1" },
      File: { space: "sp_dm", externalId: "File", version: "v1" },
      fileInspectorFields: ["name", "mimeType"],
      assetCardFields: ["title"],
    };
    const upsert = vi.fn().mockResolvedValue({ items: [] });
    const client = createMockCogniteClient({
      project: "my-project",
      instances: { upsert } as unknown as CogniteClient["instances"],
    });

    await BlueprintDMSService.saveAppConfig(
      client,
      { superuserGroupIds: ["su-1"], editorGroupIds: ["ed-1"] },
      dataModel
    );

    expect(upsert).toHaveBeenCalledWith(
      expect.objectContaining({
        items: [
          expect.objectContaining({
            externalId: APP_SETTINGS_INSTANCE_EXTERNAL_ID,
            sources: [
              expect.objectContaining({
                source: expect.objectContaining({ externalId: "AppSettings", version: "v2" }),
                properties: expect.objectContaining({
                  superuserGroupIds: ["su-1"],
                  editorGroupIds: ["ed-1"],
                  assetViewSpace: "sp_dm",
                  assetViewExternalId: "Asset",
                }),
              }),
            ],
          }),
        ],
      })
    );
    // AppSettings v2 does not hold these; a write with them would be refused, and on v3 it would
    // copy app.json defaults into DMS.
    const properties = upsert.mock.calls[0][0].items[0].sources[0].properties;
    expect(properties).not.toHaveProperty("fileInspectorFields");
    expect(properties).not.toHaveProperty("assetCardFields");
  });
});

describe("BlueprintDMSService.loadAppConfig (edge cases)", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("returns field prefs without dataModelSettings when view triplets are incomplete", async () => {
    const appSettingsNode = cdfNode(APP_SETTINGS_INSTANCE_EXTERNAL_ID, APP_SETTINGS_VIEW_V3, {
      superuserGroupIds: ["su-partial"],
      editorGroupIds: ["ed-partial"],
      fileInspectorFields: ["name"],
      assetCardFields: ["title"],
    });
    const retrieve = vi.fn().mockResolvedValue({ items: [appSettingsNode] });
    const client = createMockCogniteClient({
      project: "my-project",
      instances: { retrieve } as unknown as CogniteClient["instances"],
    });
    vi.mocked(client.views.retrieve).mockResolvedValue({
      items: [{ ...APP_SETTINGS_VIEW_V3 }],
    } as never);

    const config = await BlueprintDMSService.loadAppConfig(client);

    expect(config?.dataModelSettings).toBeNull();
    expect(config?.fileInspectorFieldsFromDms).toEqual(["name"]);
    expect(config?.assetCardFieldsFromDms).toEqual(["title"]);
  });

  it("returns full dataModelSettings when all view triplets are present", async () => {
    const appSettingsNode = cdfNode(APP_SETTINGS_INSTANCE_EXTERNAL_ID, APP_SETTINGS_VIEW_V3, {
      superuserGroupIds: [],
      editorGroupIds: [],
      assetViewSpace: "sp_dm",
      assetViewExternalId: "Asset",
      assetViewVersion: "v1",
      timeSeriesViewSpace: "sp_dm",
      timeSeriesViewExternalId: "TimeSeries",
      timeSeriesViewVersion: "v1",
      fileViewSpace: "sp_dm",
      fileViewExternalId: "File",
      fileViewVersion: "v1",
      fileInspectorFields: ["name"],
      assetCardFields: ["title"],
    });
    const retrieve = vi.fn().mockResolvedValue({ items: [appSettingsNode] });
    const client = createMockCogniteClient({
      project: "my-project",
      instances: { retrieve } as unknown as CogniteClient["instances"],
    });
    vi.mocked(client.views.retrieve).mockResolvedValue({
      items: [{ ...APP_SETTINGS_VIEW_V3 }],
    } as never);

    const config = await BlueprintDMSService.loadAppConfig(client);

    expect(config?.dataModelSettings).toMatchObject({
      Asset: { space: "sp_dm", externalId: "Asset", version: "v1" },
      "Time Series": { space: "sp_dm", externalId: "TimeSeries", version: "v1" },
      File: { space: "sp_dm", externalId: "File", version: "v1" },
      fileInspectorFields: ["name"],
      assetCardFields: ["title"],
    });
    expect(config?.fileInspectorFieldsFromDms).toBeUndefined();
  });

  it("leaves the field lists to app.json when the node has view triplets but no lists", async () => {
    // What a Settings save leaves behind: it writes the triplets and never the field lists.
    const appSettingsNode = cdfNode(APP_SETTINGS_INSTANCE_EXTERNAL_ID, APP_SETTINGS_VIEW_V3, {
      superuserGroupIds: [],
      editorGroupIds: [],
      assetViewSpace: "sp_dm",
      assetViewExternalId: "Asset",
      assetViewVersion: "v1",
      timeSeriesViewSpace: "sp_dm",
      timeSeriesViewExternalId: "TimeSeries",
      timeSeriesViewVersion: "v1",
      fileViewSpace: "sp_dm",
      fileViewExternalId: "File",
      fileViewVersion: "v1",
    });
    const retrieve = vi.fn().mockResolvedValue({ items: [appSettingsNode] });
    const client = createMockCogniteClient({
      project: "my-project",
      instances: { retrieve } as unknown as CogniteClient["instances"],
    });
    vi.mocked(client.views.retrieve).mockResolvedValue({
      items: [{ ...APP_SETTINGS_VIEW_V3 }],
    } as never);

    const config = await BlueprintDMSService.loadAppConfig(client);

    expect(config?.dataModelSettings?.fileInspectorFields).toBeUndefined();
    expect(config?.dataModelSettings?.assetCardFields).toBeUndefined();
    const merged = mergeBundledAndDmsDataModelSettings(
      { fileInspectorFields: ["mimeType"], assetCardFields: ["externalId"] },
      config?.dataModelSettings
    );
    expect(merged.fileInspectorFields).toEqual(["mimeType"]);
    expect(merged.assetCardFields).toEqual(["externalId"]);
  });
});

describe("BlueprintDMSService static global rule bundle helpers", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("saveGlobalRuleBundle upserts bundle node and syncs member edges", async () => {
    const bundle: RuleBundle = {
      id: "bundle-save",
      name: "Pressure bundle",
      description: "Desc",
      ruleGroupIds: ["rg-a", "rg-b"],
      bulkApply: false,
    };
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockResolvedValue({
      items: [bundleHasRuleGroupEdge("edge-old", "bundle-save", "rg-stale")],
    } as never);
    const upsert = vi.spyOn(client.instances, "upsert").mockResolvedValue({ items: [] } as never);
    const del = vi.spyOn(client.instances, "delete").mockResolvedValue({} as never);

    await BlueprintDMSService.saveGlobalRuleBundle(client, bundle);

    expect(upsert).toHaveBeenCalled();
    const upsertedEdges = upsert.mock.calls
      .flatMap((call) => call[0]?.items ?? [])
      .filter((item) => item.instanceType === "edge");
    expect(upsertedEdges.map((e) => e.endNode?.externalId).sort()).toEqual(["rg-a", "rg-b"].sort());
    expect(del).toHaveBeenCalled();
    const deletedIds = del.mock.calls
      .flatMap((call) => call[0] ?? [])
      .map((item) => (item as { externalId: string }).externalId);
    expect(deletedIds).toContain("edge-old");
  });

  it("saveGlobalRuleBundle refuses to remove all members without allowRemoveAllMembers", async () => {
    const bundle: RuleBundle = {
      id: "bundle-clear",
      name: "Empty members",
      ruleGroupIds: [],
    };
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockResolvedValue({
      items: [bundleHasRuleGroupEdge("edge-keep", "bundle-clear", "rg-only")],
    } as never);
    const del = vi.spyOn(client.instances, "delete").mockResolvedValue({} as never);

    await BlueprintDMSService.saveGlobalRuleBundle(client, bundle);

    expect(del).not.toHaveBeenCalled();
  });

  it("saveGlobalRuleBundle removes all members when allowRemoveAllMembers is true", async () => {
    const bundle: RuleBundle = {
      id: "bundle-clear-ok",
      name: "Clear members",
      ruleGroupIds: [],
    };
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockResolvedValue({
      items: [bundleHasRuleGroupEdge("edge-rm", "bundle-clear-ok", "rg-only")],
    } as never);
    const del = vi.spyOn(client.instances, "delete").mockResolvedValue({} as never);
    vi.spyOn(client.instances, "upsert").mockResolvedValue({ items: [] } as never);

    await BlueprintDMSService.saveGlobalRuleBundle(client, bundle, {
      allowRemoveAllMembers: true,
    });

    expect(del).toHaveBeenCalled();
  });

  it("deleteGlobalRuleBundle deletes member edges and bundle node", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockResolvedValue({
      items: [
        bundleHasRuleGroupEdge("edge-1", "bundle-del", "rg-1"),
        bundleHasRuleGroupEdge("edge-2", "bundle-del", "rg-2"),
      ],
    } as never);
    const del = vi.spyOn(client.instances, "delete").mockResolvedValue({} as never);

    await BlueprintDMSService.deleteGlobalRuleBundle(client, "bundle-del");

    const deletedIds = del.mock.calls
      .flatMap((call) => call[0] ?? [])
      .map((item) => (item as { externalId: string }).externalId);
    expect(deletedIds).toEqual(expect.arrayContaining(["edge-1", "edge-2", "bundle-del"]));
  });

  it("fetchBundleMemberGroupIds returns deduplicated group ids", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockResolvedValue({
      items: [
        bundleHasRuleGroupEdge("edge-1", "bundle-fetch", "rg-1"),
        bundleHasRuleGroupEdge("edge-2", "bundle-fetch", "rg-1"),
        bundleHasRuleGroupEdge("edge-3", "bundle-fetch", "rg-2"),
      ],
    } as never);

    const groupIds = await BlueprintDMSService.fetchBundleMemberGroupIds(client, "bundle-fetch");

    expect(groupIds).toEqual(["rg-1", "rg-2"]);
  });
});

describe("BlueprintDMSService.loadRecentCommentsForBlueprints", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("returns empty array when no blueprint ids are provided", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const list = vi.spyOn(client.instances, "list");
    const service = createDmsService(client);

    const comments = await service.loadRecentCommentsForBlueprints([], new Date("2025-01-01"));

    expect(comments).toEqual([]);
    expect(list).not.toHaveBeenCalled();
  });

  it("returns recent comments sorted from DMS", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintComments: [
        blueprintCommentNode("comment-recent", "bp-a", {
          text: "Recent activity",
          createdAt: "2025-06-15T12:00:00.000Z",
        }),
      ],
    });

    const service = createDmsService(client);
    const comments = await service.loadRecentCommentsForBlueprints(
      ["bp-a", "bp-b"],
      new Date("2025-06-01T00:00:00.000Z")
    );

    expect(comments).toHaveLength(1);
    expect(comments[0]).toMatchObject({
      externalId: "comment-recent",
      text: "Recent activity",
      blueprintExternalId: "bp-a",
    });
  });
});

describe("BlueprintDMSService.save (rule bundles, shape assignments, access)", () => {
  const blueprintId = "bp-save-rich";
  const ruleGroupId = "rg-shape";
  const bundleId = "bundle-local";
  const granteeUserId = "user-grantee";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("persists rule bundles, shape rule groups, and access right nodes", async () => {
    const shapeDmsId = `${blueprintId}_shape_rect-1`;
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleGroupEdges: [],
      blueprintHasRuleBundleEdges: [],
    });
    installRetrieveRouter(client, {
      [granteeUserId]: blueprintUserNode(granteeUserId, "grantee@example.com"),
    });

    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      name: "Rich save",
      ornateShapes: [ornateRect("rect-1")],
      ruleGroups: [
        makeRuleGroup({
          id: ruleGroupId,
          name: "Shape group",
          rules: [makeRule({ id: "rule-1", expression: "value > 1" })],
        }),
      ],
      ruleBundles: [
        {
          id: bundleId,
          name: "Local bundle",
          description: "Bundle desc",
          ruleGroupIds: [ruleGroupId],
          enabled: true,
          bulkApply: false,
        },
      ],
      shapeRuleGroups: {
        "rect-1": [ruleGroupId],
        "missing-shape": [ruleGroupId],
      },
      accessRights: [{ email: "grantee@example.com", access: "READ" }],
    });

    await service.save(blueprint, { forceFullSave: true });

    const upsertedItems = upsert.mock.calls.flatMap((call) => call[0]?.items ?? []);
    const externalIds = upsertedItems.map((item) => item.externalId);
    expect(externalIds).toEqual(expect.arrayContaining([bundleId, ruleGroupId, blueprintId]));
    expect(
      upsertedItems.some(
        (item) =>
          item.instanceType === "edge" &&
          item.type === SHAPE_HAS_RULE_GROUP_EDGE &&
          item.startNode?.externalId === shapeDmsId
      )
    ).toBe(true);
    expect(
      upsertedItems.some(
        (item) => item.instanceType === "node" && String(item.externalId).includes("_access_")
      )
    ).toBe(true);
  });

  it("removes stale rule bundle links on save", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleBundleEdges: [
        blueprintHasRuleBundleEdge("edge-kept", blueprintId, bundleId),
        blueprintHasRuleBundleEdge("edge-removed", blueprintId, "bundle-removed"),
      ],
      ruleBundleConfigs: [ruleBundleConfigNode("cfg-removed", blueprintId, "bundle-removed")],
    });

    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      ruleGroups: [],
      ruleBundles: [{ id: bundleId, name: "Kept bundle", ruleGroupIds: [], enabled: true }],
      shapeRuleGroups: {},
    });

    await service.save(blueprint, { forceFullSave: true });

    const deletedIds = deleteSpy.mock.calls
      .flatMap((call) => call[0] ?? [])
      .map((item) => (item as { externalId: string }).externalId);
    expect(deletedIds).toEqual(expect.arrayContaining(["edge-removed", "cfg-removed"]));
    expect(deletedIds).not.toContain("edge-kept");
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

  it("rebuilds only changed shapes between saves, and still writes the change", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);
    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);
    const save = (x: number) =>
      service.save(
        makeBlueprintDefinition({
          externalId: blueprintId,
          ornateShapes: [
            { ...ornateRect("rect-1"), attrs: { ...ornateRect("rect-1").attrs, x } },
            ornateRect("rect-2"),
          ],
          ruleGroups: [],
          ruleBundles: [],
          shapeRuleGroups: {},
        })
      );

    await save(10);
    upsert.mockClear();
    await save(99);

    const shapeWrites = upsert.mock.calls
      .flatMap(
        ([req]) => (req as { items: Array<{ externalId: string; sources?: unknown[] }> }).items
      )
      .filter((i) => i.externalId.includes("_shape_"));
    expect(shapeWrites.map((i) => i.externalId)).toEqual([`${blueprintId}_shape_rect-1`]);
    expect(JSON.stringify(shapeWrites[0])).toContain('"x":99');
    vi.restoreAllMocks();
  });

  it("updateAccess writes only the blueprint's visibility and its access rights", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);
    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);

    await service.updateAccess(blueprintId, [{ email: "bob@test.com", access: "READ" }], "PUBLIC");

    const items = upsert.mock.calls.flatMap(([req]) => (req as { items: never[] }).items) as Array<{
      externalId: string;
      sources?: Array<{ source: { externalId: string }; properties: Record<string, unknown> }>;
    }>;
    const views = items.map((i) => i.sources?.[0]?.source.externalId);
    expect(views).not.toContain(CANVAS_SHAPE_VIEW.externalId);
    const blueprintNode = items.find((i) => i.externalId === blueprintId);
    expect(blueprintNode?.sources?.[0].properties).toMatchObject({ visibility: "PUBLIC" });
    expect(blueprintNode?.sources?.[0].properties).not.toHaveProperty("shapes");
    expect(items.some((i) => i.externalId.startsWith(`${blueprintId}_access_`))).toBe(true);
    vi.restoreAllMocks();
  });

  it("renameBlueprint writes only the name, last-edited time and updatedBy on the blueprint node", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);
    const root = digitalBlueprintNode(blueprintId, "Old name");
    Object.assign(root.properties[BLUEPRINT_SPACE][viewPropertyKey(DIGITAL_BLUEPRINT_VIEW)], {
      description: "A description of its own",
    });
    installRetrieveRouter(client, { [blueprintId]: root });
    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);

    await service.renameBlueprint(blueprintId, "Renamed");

    const items = upsert.mock.calls.flatMap(([req]) => (req as { items: never[] }).items) as Array<{
      externalId: string;
      sources?: Array<{ properties: Record<string, unknown> }>;
    }>;
    const blueprintItems = items.filter((i) => i.externalId === blueprintId);
    expect(blueprintItems).toHaveLength(1);
    const keys = Object.keys(blueprintItems[0].sources?.[0].properties ?? {});
    expect(keys.filter((k) => k !== "updatedBy").sort()).toEqual(["lastOpened", "name"]);
    expect(blueprintItems[0].sources?.[0].properties.name).toBe("Renamed");
    expect(
      Number.isNaN(Date.parse(String(blueprintItems[0].sources?.[0].properties.lastOpened)))
    ).toBe(false);
    vi.restoreAllMocks();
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

describe("BlueprintDMSService.load (rich definition mapping)", () => {
  const blueprintId = "bp-rich-load";
  const ownerUserId = "user-owner";
  const granteeUserId = "user-grantee";
  const ruleGroupId = "rg-loaded";
  const bundleId = "bundle-loaded";
  const shapeDmsId = `${blueprintId}_shape_rect-1`;

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("maps access rights, smart tags, background files, bundles, and shape rule groups", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      canvasShapes: [canvasShapeNode(shapeDmsId, blueprintId)],
      blueprintHasRuleGroupEdges: [
        blueprintHasRuleGroupEdge("edge-bp-rg", blueprintId, ruleGroupId),
      ],
      blueprintHasRuleBundleEdges: [
        blueprintHasRuleBundleEdge("edge-bp-bundle", blueprintId, bundleId),
      ],
      bundleHasRuleGroupEdges: [bundleHasRuleGroupEdge("edge-bundle-rg", bundleId, ruleGroupId)],
      shapeHasRuleGroupEdges: [shapeHasRuleGroupEdge("edge-shape-rg", shapeDmsId, ruleGroupId)],
      rulesForGroups: [ruleNode("rule-loaded", ruleGroupId)],
      ruleGroupConfigs: [ruleGroupConfigNode("cfg-rg", blueprintId, ruleGroupId)],
      ruleBundleConfigs: [ruleBundleConfigNode("cfg-bundle", blueprintId, bundleId)],
    });
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "Rich blueprint", {
        visibility: "PROTECTED",
        createdBy: { externalId: ownerUserId },
        shapes: [{ space: BLUEPRINT_SPACE, externalId: shapeDmsId }],
        accessRights: [{ space: BLUEPRINT_SPACE, externalId: "ar-1" }],
        smartTags: [{ space: BLUEPRINT_SPACE, externalId: "tag-1" }],
        backgroundFiles: [{ space: BLUEPRINT_SPACE, externalId: "bg-1" }],
      }),
      [ownerUserId]: blueprintUserNode(ownerUserId, "owner@example.com"),
      [granteeUserId]: blueprintUserNode(granteeUserId, "grantee@example.com"),
      [ruleGroupId]: ruleGroupNode(ruleGroupId, "Loaded group"),
      [bundleId]: ruleBundleNode(bundleId, "Loaded bundle", { description: "Bundle desc" }),
      "ar-1": accessRightNode("ar-1", granteeUserId, "WRITE"),
      "tag-1": smartTagNode("tag-1"),
      "bg-1": backgroundFileNode("bg-1"),
    });

    const service = createDmsService(client, { role: "editor", email: "viewer@example.com" });
    const { definition, reference } = await service.load(blueprintId);

    expect(definition.accessRights).toEqual([
      expect.objectContaining({ email: "grantee@example.com", access: "WRITE" }),
    ]);
    expect(definition.timeSeriesTags).toHaveLength(1);
    expect(definition.nonPDFFiles).toHaveLength(1);
    expect(definition.ruleBundles).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          id: bundleId,
          name: "Loaded bundle",
          ruleGroupIds: [ruleGroupId],
        }),
      ])
    );
    expect(definition.shapeRuleGroups?.["rect-1"]).toEqual([ruleGroupId]);
    expect(definition.createdBy.email).toBe("owner@example.com");
    expect(reference.visibility).toBe("PROTECTED");
    expect(service.getAccessRights(reference)).toBe("READ");
  });
});

describe("BlueprintDMSService.getAccessRights (visibility)", () => {
  it("returns READ for PROTECTED blueprints", () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client, { role: "editor", email: "viewer@example.com" });
    expect(
      service.getAccessRights(
        makeBlueprintReference({
          externalId: "bp-protected",
          name: "Protected",
          createdBy: {
            email: "owner@example.com",
            uid: "owner",
            cdfUserExternalId: "owner",
            role: "viewer",
          },
          visibility: "PROTECTED",
          accessRights: [],
        })
      )
    ).toBe("READ");
  });
});

describe("BlueprintDMSService.list (error handling)", () => {
  it("rethrows when DMS list fails", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockRejectedValue(new Error("dms list down"));
    const service = createDmsService(client);

    await expect(service.list()).rejects.toThrow("dms list down");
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

describe("BlueprintDMSService.save (additional edge cases)", () => {
  const blueprintId = "bp-save-edge";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("skips upsert when blueprint state is unchanged since last save", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-07-31T12:00:00.000Z"));
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);
    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      lastOpened: Date.now(),
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    await service.save(blueprint, { forceFullSave: true });
    upsert.mockClear();
    const skipped = await service.save({ ...blueprint, lastOpened: 1_234 });

    expect(upsert).not.toHaveBeenCalled();
    // A save that wrote nothing is not a new "last edited" time.
    expect(skipped.lastOpened).toBe(1_234);
    vi.useRealTimers();
  });

  it("persists library rule group content via saveGlobalRuleGroup when a superuser saves", async () => {
    const globalGroup = makeRuleGroup({
      id: "rg-global-on-bp",
      name: "Global on blueprint",
      isGlobal: true,
      rules: [
        makeRule({
          id: "rule-global",
          expression: "pressure > 50",
          output: { fill: "#123456" },
        }),
      ],
    });
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, { rulesForGroups: [] });
    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client, { role: "superuser" });
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      ruleGroups: [globalGroup],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    await service.save(blueprint, { forceFullSave: true });

    const upsertedIds = upsert.mock.calls
      .flatMap((call) => call[0]?.items ?? [])
      .map((item) => item.externalId);
    expect(upsertedIds).toEqual(
      expect.arrayContaining(["rg-global-on-bp", "rule-global", "rule-global_output"])
    );
  });

  it("never writes library rule group content when an editor saves the blueprint", async () => {
    const globalGroup = makeRuleGroup({
      id: "rg-global-on-bp",
      name: "Global on blueprint",
      isGlobal: true,
      rules: [makeRule({ id: "rule-global", expression: "pressure > 50" })],
    });
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, { rulesForGroups: [] });
    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);

    await service.save(
      makeBlueprintDefinition({
        externalId: blueprintId,
        ruleGroups: [globalGroup],
        ruleBundles: [],
        shapeRuleGroups: {},
      }),
      { forceFullSave: true }
    );

    const upsertedIds = upsert.mock.calls
      .flatMap((call) => call[0]?.items ?? [])
      .map((item) => item.externalId);
    expect(upsertedIds).not.toContain("rg-global-on-bp");
    expect(upsertedIds).not.toContain("rule-global");
    expect(upsertedIds).not.toContain("rule-global_output");
    // The blueprint still links the group.
    expect(upsertedIds).toContain(`${blueprintId}_rgcfg_rg-global-on-bp`);
  });

  it("deletes orphan rules not present in blueprint state during save", async () => {
    const groupId = "rg-prune";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      rulesForGroups: [ruleNode("rule-kept", groupId), ruleNode("rule-orphan", groupId)],
    });
    const deleteSpy = vi.spyOn(client.instances, "delete");
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      ruleGroups: [
        makeRuleGroup({
          id: groupId,
          rules: [makeRule({ id: "rule-kept", expression: "true" })],
        }),
      ],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    await service.save(blueprint, { forceFullSave: true });

    const deletedIds = deleteSpy.mock.calls
      .flatMap((call) => call[0] ?? [])
      .map((item) => (item as { externalId: string }).externalId);
    expect(deletedIds).toContain("rule-orphan");
  });

  it("continues save when syncRuleBundlesBeforeSave cannot list bundle edges", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    const listSpy = vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      if (isBlueprintHasRuleBundleEdgeList(req)) {
        throw new Error("bundle edge list failed");
      }
      return { items: [] } as never;
    });
    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      ruleBundles: [{ id: "bundle-1", name: "B1", ruleGroupIds: [] }],
      ruleGroups: [],
      shapeRuleGroups: {},
    });

    await expect(service.save(blueprint, { forceFullSave: true })).resolves.toBeDefined();
    expect(listSpy).toHaveBeenCalled();
    expect(upsert).toHaveBeenCalled();
  });
});

describe("BlueprintDMSService.loadRulesPhase (legacy and shape metadata)", () => {
  const blueprintId = "bp-legacy-rules";

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("falls back to legacy shapeRuleSets JSON when blueprint has no canvas shapes", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);
    const service = createDmsService(client);
    const blueprintProps = {
      externalId: blueprintId,
      space: BLUEPRINT_SPACE,
      name: "Legacy rules",
      lastOpened: "2025-06-01T00:00:00.000Z",
      shapes: [],
      shapeRuleSets: { "legacy-shape": ["rg-legacy"] },
    };

    const result = await service.loadRulesPhase(blueprintProps, []);

    expect(result.shapeRuleGroups).toEqual({ "legacy-shape": ["rg-legacy"] });
  });

  it("maps default styles and timeseries metadata from canvas shapes on full load", async () => {
    const shapeDmsId = `${blueprintId}_shape_ts-1`;
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      canvasShapes: [
        canvasShapeNode(shapeDmsId, blueprintId, "ts-1", {
          defaultFill: "#aabbcc",
          coreTimeseriesExternalId: "ts-ext-1",
        }),
      ],
    });
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "TS blueprint", {
        shapes: [{ space: BLUEPRINT_SPACE, externalId: shapeDmsId }],
      }),
    });

    const service = createDmsService(client);
    const { definition } = await service.load(blueprintId);

    expect(definition.defaultStyleAttributesByOrnateShapeId?.["ts-1"]).toEqual({
      fill: "#aabbcc",
    });
    expect(definition.ornateShapes).toHaveLength(1);
  });
});

describe("BlueprintDMSService.fetchBundleMemberGroupIds (error path)", () => {
  it("returns empty list when edge list fails", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockRejectedValue(new Error("edges down"));

    const groupIds = await BlueprintDMSService.fetchBundleMemberGroupIds(client, "bundle-err");

    expect(groupIds).toEqual([]);
  });
});

describe("BlueprintDMSService.load (graph query and bundle fallbacks)", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("loads shape rule groups via instances.query when graph traversal succeeds", async () => {
    const blueprintId = "bp-query-edges";
    const shapeDmsId = `${blueprintId}_shape_rect-1`;
    const ruleGroupId = "rg-query";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    vi.spyOn(client.instances, "query").mockResolvedValue({
      items: {
        sEdges: [shapeHasRuleGroupEdge("edge-query", shapeDmsId, ruleGroupId)],
      },
    } as never);
    installDmsListMock(client, {
      blueprintHasRuleGroupEdges: [
        blueprintHasRuleGroupEdge("edge-bp-rg", blueprintId, ruleGroupId),
      ],
      rulesForGroups: [ruleNode("rule-q", ruleGroupId)],
      ruleGroupConfigs: [ruleGroupConfigNode("cfg-q", blueprintId, ruleGroupId)],
      canvasShapes: [canvasShapeNode(shapeDmsId, blueprintId)],
    });
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "Query load"),
      [ruleGroupId]: ruleGroupNode(ruleGroupId, "Query group"),
    });

    const service = createDmsService(client);
    const { definition } = await service.load(blueprintId);

    expect(definition.shapeRuleGroups?.["rect-1"]).toEqual([ruleGroupId]);
  });

  it("returns empty ruleBundles when bundle nodes cannot be retrieved", async () => {
    const blueprintId = "bp-missing-bundle";
    const bundleId = "bundle-missing";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleBundleEdges: [
        blueprintHasRuleBundleEdge("edge-bundle", blueprintId, bundleId),
      ],
      canvasShapes: [],
    });
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "No bundle node"),
    });

    const service = createDmsService(client);
    const { definition } = await service.load(blueprintId);

    expect(definition.ruleBundles).toBeUndefined();
  });
});

describe("BlueprintDMSService.save (gradient rules and bindings)", () => {
  it("persists gradient rules with property bindings", async () => {
    const blueprintId = "bp-gradient-save";
    const groupId = "rg-gradient";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, { rulesForGroups: [] });
    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      ruleGroups: [
        makeRuleGroup({
          id: groupId,
          rules: [
            makeRule({
              id: "rule-gradient",
              type: "gradient",
              name: "Gradient rule",
              expression: "value > 0",
              output: {
                gradient: "linear",
                colorScale: ["#000000", "#ffffff"],
                gradientMin: 0,
                gradientMax: 100,
              },
              propertyBinding: [
                {
                  space: "sp_dm",
                  view: "Asset",
                  version: "v1",
                  property: "pressure",
                  extractor: "value",
                },
              ],
            }),
          ],
        }),
      ],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    await service.save(blueprint, { forceFullSave: true });

    const upsertedItems = upsert.mock.calls.flatMap((call) => call[0]?.items ?? []);
    const ruleNodeItem = upsertedItems.find((item) => item.externalId === "rule-gradient");
    expect(ruleNodeItem?.sources?.[0]?.properties).toMatchObject({
      ruleType: "gradient",
      name: "Gradient rule",
    });
    expect(
      upsertedItems.some((item) => String(item.externalId).startsWith("rule-gradient_bind_"))
    ).toBe(true);
  });
});

describe("BlueprintDMSService.loadRulesPhase (invalid legacy JSON)", () => {
  it("returns empty shapeRuleGroups when legacy JSON is invalid", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client);
    const service = createDmsService(client);

    const result = await service.loadRulesPhase(
      {
        externalId: "bp-bad-json",
        space: BLUEPRINT_SPACE,
        name: "Bad JSON",
        lastOpened: "2025-06-01T00:00:00.000Z",
        shapes: [],
        shapeRuleSets: "{not-valid-json",
      },
      []
    );

    expect(result.shapeRuleGroups).toEqual({});
  });
});

describe("BlueprintDMSService.load (shape tree and save resilience)", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("reconstructs parent/child ornate shape trees from canvas shapes", async () => {
    const blueprintId = "bp-shape-tree";
    const parentDmsId = `${blueprintId}_shape_group-1`;
    const childDmsId = `${blueprintId}_shape_child-1`;
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      canvasShapes: [
        canvasShapeNode(parentDmsId, blueprintId, "group-1"),
        canvasShapeNode(childDmsId, blueprintId, "child-1", { parentShapeId: parentDmsId }),
      ],
    });
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "Shape tree", {
        shapes: [
          { space: BLUEPRINT_SPACE, externalId: parentDmsId },
          { space: BLUEPRINT_SPACE, externalId: childDmsId },
        ],
      }),
    });

    const service = createDmsService(client);
    const { definition } = await service.load(blueprintId);

    expect(definition.ornateShapes).toHaveLength(1);
    expect(definition.ornateShapes[0]?.children).toHaveLength(1);
    expect(definition.ornateShapes[0]?.children?.[0]?.attrs?.id).toBe("child-1");
  });

  it("grants WRITE when creator matches by uid", () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client, {
      role: "editor",
      email: "other@example.com",
      uid: "creator-uid",
    });
    expect(
      service.getAccessRights(
        makeBlueprintReference({
          externalId: "bp-uid-owner",
          name: "Owned",
          createdBy: {
            email: "owner@example.com",
            uid: "creator-uid",
            cdfUserExternalId: "owner-cdf",
            role: "viewer",
          },
          visibility: "PRIVATE",
          accessRights: [],
        })
      )
    ).toBe("WRITE");
  });

  it("fails the save when syncRuleGroupsBeforeSave cannot list edges", async () => {
    const blueprintId = "bp-sync-rg-fail";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      if (isBlueprintHasRuleGroupEdgeList(req)) {
        throw new Error("rule group edge list failed");
      }
      return { items: [] } as never;
    });
    const service = createDmsService(client);
    const blueprint = makeBlueprintDefinition({
      externalId: blueprintId,
      ruleGroups: [makeRuleGroup({ id: "rg-1" })],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    // The unlink step cannot run, so the save must fail (and retry) instead of skipping it.
    await expect(service.save(blueprint, { forceFullSave: true })).rejects.toThrow(
      "rule group edge list failed"
    );
  });

  it("loads legacy blueprint.hasRuleSet graph when no rule groups are linked", async () => {
    const blueprintId = "bp-legacy-ruleset";
    const ruleSetId = "rs-legacy";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      blueprintHasRuleGroupEdges: [],
      blueprintHasRuleSetEdges: [blueprintHasRuleSetEdge("edge-rs", blueprintId, ruleSetId)],
      rulesForGroups: [legacyRuleNode("rule-legacy", ruleSetId)],
    });
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "Legacy rule set BP"),
      [ruleSetId]: ruleSetNode(ruleSetId, "Legacy set"),
    });

    const service = createDmsService(client);
    const { definition } = await service.load(blueprintId);

    expect(definition.ruleGroups).toHaveLength(1);
    expect(definition.ruleGroups?.[0]).toMatchObject({
      id: ruleSetId,
      name: "Legacy set",
    });
    expect(definition.ruleGroups?.[0]?.rules?.[0]?.id).toBe("rule-legacy");
  });
});

describe("BlueprintDMSService.list (pagination and error resilience)", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("aggregates blueprints across paginated list pages", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    let digitalBlueprintPages = 0;
    vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      if (
        req.instanceType === "node" &&
        listViewExternalId(req) === DIGITAL_BLUEPRINT_VIEW.externalId
      ) {
        digitalBlueprintPages += 1;
        if (digitalBlueprintPages === 1) {
          return {
            items: [digitalBlueprintNode("bp-page-1", "Page 1", { visibility: "PUBLIC" })],
            nextCursor: "page-2",
          } as never;
        }
        return {
          items: [digitalBlueprintNode("bp-page-2", "Page 2", { visibility: "PUBLIC" })],
        } as never;
      }
      return { items: [] } as never;
    });

    const service = createDmsService(client);
    const refs = await service.list();

    expect(refs.map((r) => r.externalId).sort()).toEqual(["bp-page-1", "bp-page-2"]);
    expect(digitalBlueprintPages).toBe(2);
  });

  it("returns blueprints when user retrieve throws during list", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      digitalBlueprints: [
        digitalBlueprintNode("bp-owner-missing", "Owned", {
          visibility: "PUBLIC",
          createdBy: { externalId: "user-missing" },
        }),
      ],
    });
    vi.spyOn(client.instances, "retrieve").mockRejectedValue(new Error("user retrieve failed"));

    const service = createDmsService(client);
    const refs = await service.list();

    expect(refs).toHaveLength(1);
    expect(refs[0]?.externalId).toBe("bp-owner-missing");
    expect(refs[0]?.createdBy.email).toBe("user-missing");
  });
});

describe("BlueprintDMSService.listGlobalImportableRuleGroups (pagination and errors)", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("returns empty list when DMS list throws", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockRejectedValue(new Error("dms down"));

    const service = createDmsService(client);
    const groups = await service.listGlobalImportableRuleGroups("bp-1", []);

    expect(groups).toEqual([]);
  });

  it("paginates past an empty first page", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    let pageCalls = 0;
    vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      if (listViewExternalId(req) === BLUEPRINT_RULE_GROUP_VIEW.externalId) {
        pageCalls += 1;
        if (pageCalls === 1) {
          return { items: [], nextCursor: "page-2" } as never;
        }
        return {
          items: [
            cdfNode("rg-page-2", BLUEPRINT_RULE_GROUP_VIEW, {
              name: "Global page 2",
              isGlobal: true,
              tags: ["pressure"],
            }),
          ],
        } as never;
      }
      return { items: [] } as never;
    });

    const service = createDmsService(client);
    const groups = await service.listGlobalImportableRuleGroups("bp-1", []);

    expect(groups).toEqual([{ id: "rg-page-2", name: "Global page 2", tags: ["pressure"] }]);
    expect(pageCalls).toBe(2);
  });

  it("omits tags when global group has no tags array", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, {
      globalRuleGroups: [
        cdfNode("rg-no-tags", BLUEPRINT_RULE_GROUP_VIEW, { name: "Plain", isGlobal: true }),
      ],
    });

    const service = createDmsService(client);
    const groups = await service.listGlobalImportableRuleGroups("bp-1", []);

    expect(groups).toEqual([{ id: "rg-no-tags", name: "Plain" }]);
  });
});

describe("BlueprintDMSService.listGlobalImportableRuleBundlesWithGroupIds (pagination)", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("returns empty list when bundle list throws", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockRejectedValue(new Error("bundle list failed"));

    const service = createDmsService(client);
    const bundles = await service.listGlobalImportableRuleBundlesWithGroupIds("bp-1", []);

    expect(bundles).toEqual([]);
  });

  it("paginates bundle.hasRuleGroup edges across cursor pages", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    let edgePageCalls = 0;
    vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      if (
        req.instanceType === "node" &&
        listViewExternalId(req) === BLUEPRINT_RULE_BUNDLE_VIEW.externalId
      ) {
        return {
          items: [ruleBundleNode("bundle-paged", "Paged bundle")],
        } as never;
      }
      if (isBundleHasRuleGroupEdgeList(req)) {
        edgePageCalls += 1;
        if (edgePageCalls === 1) {
          return {
            items: [bundleHasRuleGroupEdge("edge-p1", "bundle-paged", "rg-page-1")],
            nextCursor: "edge-page-2",
          } as never;
        }
        return {
          items: [bundleHasRuleGroupEdge("edge-p2", "bundle-paged", "rg-page-2")],
        } as never;
      }
      return { items: [] } as never;
    });

    const service = createDmsService(client);
    const bundles = await service.listGlobalImportableRuleBundlesWithGroupIds("bp-1", []);

    expect(bundles).toEqual([
      {
        id: "bundle-paged",
        name: "Paged bundle",
        ruleGroupIds: ["rg-page-1", "rg-page-2"],
      },
    ]);
    expect(edgePageCalls).toBe(2);
  });

  it("returns bundles with empty ruleGroupIds when edge list fails", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      if (
        req.instanceType === "node" &&
        listViewExternalId(req) === BLUEPRINT_RULE_BUNDLE_VIEW.externalId
      ) {
        return { items: [ruleBundleNode("bundle-no-edges", "No edges")] } as never;
      }
      if (isBundleHasRuleGroupEdgeList(req)) {
        throw new Error("edge list failed");
      }
      return { items: [] } as never;
    });

    const service = createDmsService(client);
    const bundles = await service.listGlobalImportableRuleBundlesWithGroupIds("bp-1", []);

    expect(bundles).toEqual([{ id: "bundle-no-edges", name: "No edges", ruleGroupIds: [] }]);
  });
});

describe("BlueprintDMSService static global rule group helpers (error paths)", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("saveGlobalRuleGroup proceeds when pre-save rule list fails", async () => {
    const group = makeRuleGroup({
      id: "rg-save-list-fail",
      rules: [makeRule({ id: "rule-keep", expression: "true" })],
    });
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockRejectedValue(new Error("list failed"));
    const upsert = vi.spyOn(client.instances, "upsert").mockResolvedValue({ items: [] } as never);

    await BlueprintDMSService.saveGlobalRuleGroup(client, group);

    expect(upsert).toHaveBeenCalled();
  });

  it("saveGlobalRuleGroup paginates orphan rule discovery across pages", async () => {
    const group = makeRuleGroup({
      id: "rg-save-paginate",
      rules: [makeRule({ id: "rule-kept", expression: "true" })],
    });
    const client = createMockCogniteClient({ project: "test-project" });
    let ruleListCalls = 0;
    vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      if (listViewExternalId(req) === BLUEPRINT_RULE_VIEW.externalId) {
        ruleListCalls += 1;
        if (ruleListCalls === 1) {
          return {
            items: [
              cdfNode("rule-orphan-p1", BLUEPRINT_RULE_VIEW, {
                ruleGroup: { externalId: group.id },
              }),
            ],
            nextCursor: "rules-page-2",
          } as never;
        }
        return {
          items: [
            cdfNode("rule-orphan-p2", BLUEPRINT_RULE_VIEW, { ruleGroup: { externalId: group.id } }),
          ],
        } as never;
      }
      return { items: [] } as never;
    });
    const del = vi.spyOn(client.instances, "delete").mockResolvedValue({} as never);
    vi.spyOn(client.instances, "upsert").mockResolvedValue({ items: [] } as never);

    await BlueprintDMSService.saveGlobalRuleGroup(client, group);

    expect(ruleListCalls).toBe(2);
    expect(del).toHaveBeenCalled();
  });

  it("deleteGlobalRuleGroup falls back to caller rule ids when DMS list fails", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockRejectedValue(new Error("list failed"));
    const del = vi.spyOn(client.instances, "delete").mockResolvedValue({} as never);

    await BlueprintDMSService.deleteGlobalRuleGroup(client, "rg-del-fallback", ["rule-fallback"]);

    const deletedIds = del.mock.calls
      .flatMap((call) => call[0] ?? [])
      .map((item) => (item as { externalId: string }).externalId);
    expect(deletedIds).toEqual(expect.arrayContaining(["rg-del-fallback", "rule-fallback"]));
  });

  it("fetchGlobalRuleGroupFull tolerates retrieve failure for group metadata", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockResolvedValue({ items: [] } as never);
    vi.spyOn(client.instances, "retrieve").mockRejectedValue(new Error("retrieve failed"));

    const group = await BlueprintDMSService.fetchGlobalRuleGroupFull(client, "rg-meta-fail");

    expect(group).toMatchObject({ id: "rg-meta-fail", name: "rg-meta-fail", rules: [] });
  });
});

describe("BlueprintDMSService.ensureBlueprintUser (error path)", () => {
  it("creates user when retrieve throws", async () => {
    const user: User = {
      email: "fail@example.com",
      uid: "uid-fail",
      cdfUserExternalId: "cdf-fail",
      role: "editor",
    };
    const expectedId = getBlueprintUserExternalId(user);
    const retrieve = vi.fn().mockRejectedValue(new Error("retrieve failed"));
    const upsert = vi.fn().mockResolvedValue({ items: [] });
    const client = createMockCogniteClient({
      project: "test-project",
      instances: { retrieve, upsert } as unknown as CogniteClient["instances"],
    });

    const externalId = await BlueprintDMSService.ensureBlueprintUser(client, user);

    expect(externalId).toBe(expectedId);
    expect(upsert).toHaveBeenCalled();
  });
});

describe("BlueprintDMSService.loadRecentCommentsForBlueprints (error path)", () => {
  it("rejects when activity feed list fails", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockRejectedValue(new Error("feed failed"));
    const service = createDmsService(client);

    await expect(
      service.loadRecentCommentsForBlueprints(["bp-a"], new Date("2025-06-01"))
    ).rejects.toThrow("feed failed");
  });
});

describe("BlueprintDMSService.saveBlueprintComment (optional params)", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("upserts blueprint-level comment when shapeId and parent are absent", async () => {
    const blueprintId = "bp-comment-root";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "Public", { visibility: "PUBLIC" }),
    });

    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client, { role: "editor", email: "test@example.com" });

    const commentId = await service.saveBlueprintComment({
      blueprintExternalId: blueprintId,
      shapeId: null,
      parentCommentExternalId: null,
      text: "Root comment",
      authorEmail: "test@example.com",
      mentionedEmails: [],
    });

    expect(commentId).toMatch(/^comment-/);
    const upsertedItems = upsert.mock.calls.flatMap((call) => call[0]?.items ?? []);
    expect(
      upsertedItems.some(
        (item) =>
          item.instanceType === "node" &&
          item.sources?.[0]?.properties?.text === "Root comment" &&
          item.sources?.[0]?.properties?.shape == null
      )
    ).toBe(true);
  });

  it("upserts reply comment when parentCommentExternalId is provided", async () => {
    const blueprintId = "bp-comment-reply";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "Public", { visibility: "PUBLIC" }),
    });

    const upsert = vi.spyOn(client.instances, "upsert");
    const service = createDmsService(client, { role: "editor", email: "test@example.com" });

    await service.saveBlueprintComment({
      blueprintExternalId: blueprintId,
      shapeId: "shape-1",
      parentCommentExternalId: "comment-parent",
      text: "Reply text",
      authorEmail: "test@example.com",
      mentionedEmails: ["other@example.com"],
    });

    const upsertedItems = upsert.mock.calls.flatMap((call) => call[0]?.items ?? []);
    const replyNode = upsertedItems.find((item) => {
      if (item.instanceType !== "node") return false;
      const props = item.sources?.[0]?.properties as Record<string, unknown> | undefined;
      const parent = props?.parentComment as { externalId?: string } | undefined;
      return parent?.externalId === "comment-parent";
    });
    expect(replyNode).toBeDefined();
    const props = replyNode?.sources?.[0]?.properties as Record<string, unknown> | undefined;
    const parent = props?.parentComment as { externalId?: string } | undefined;
    expect(parent?.externalId).toBe("comment-parent");
  });
});

describe("BlueprintDMSService.listGlobalImportableRuleBundles (pagination)", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("paginates global bundle list across cursor pages", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    let pageCalls = 0;
    vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      if (listViewExternalId(req) === BLUEPRINT_RULE_BUNDLE_VIEW.externalId) {
        pageCalls += 1;
        if (pageCalls === 1) {
          return { items: [], nextCursor: "bundle-page-2" } as never;
        }
        return {
          items: [ruleBundleNode("bundle-page-2", "Paged bundle", { description: "From page 2" })],
        } as never;
      }
      return { items: [] } as never;
    });

    const service = createDmsService(client);
    const bundles = await service.listGlobalImportableRuleBundles("bp-1", []);

    expect(bundles).toEqual([
      { id: "bundle-page-2", name: "Paged bundle", description: "From page 2" },
    ]);
    expect(pageCalls).toBe(2);
  });
});

describe("BlueprintDMSService.load (user resolution edge cases)", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("loads blueprint when createdBy user node is missing from DMS", async () => {
    const blueprintId = "bp-missing-user";
    const ownerUserId = "test@example.com";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, { canvasShapes: [] });
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "No user node", {
        visibility: "PUBLIC",
        createdBy: { externalId: ownerUserId },
      }),
    });

    const service = createDmsService(client);
    const { definition } = await service.load(blueprintId);

    expect(definition.externalId).toBe(blueprintId);
    expect(definition.createdBy.email).toBe(ownerUserId);
  });

  it("grants WRITE to creator on PRIVATE blueprint when BlueprintUser node is missing", async () => {
    const blueprintId = "bp-private-missing-user";
    const ownerEmail = "test@example.com";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    installDmsListMock(client, { canvasShapes: [] });
    installRetrieveRouter(client, {
      [blueprintId]: digitalBlueprintNode(blueprintId, "Private missing user", {
        visibility: "PRIVATE",
        createdBy: { externalId: ownerEmail },
      }),
    });

    const service = createDmsService(client, { role: "editor", email: ownerEmail });
    const { definition, reference } = await service.load(blueprintId);

    expect(definition.createdBy.email).toBe(ownerEmail);
    expect(service.getAccessRights(reference)).toBe("WRITE");
  });
});

describe("BlueprintDMSService.backfillCanvasShapeTier1FilterFields (error path)", () => {
  it("rejects when shape list fails", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockRejectedValue(new Error("list failed"));
    const service = createDmsService(client);

    await expect(service.backfillCanvasShapeTier1FilterFields("bp-fail")).rejects.toThrow(
      "list failed"
    );
  });
});

describe("BlueprintDMSService.list (empty blueprint nodes)", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("returns empty array when no blueprint nodes match schema filter", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    vi.spyOn(client.instances, "list").mockResolvedValue({
      items: [
        {
          instanceType: "node",
          externalId: "schema-node",
          space: BLUEPRINT_SPACE,
          properties: {},
        },
      ],
    } as never);

    const service = createDmsService(client);
    const refs = await service.list();
    expect(refs).toEqual([]);
  });
});

describe("BlueprintDMSService.getAccessRights (editor without grant)", () => {
  it("returns NONE for private blueprint when caller is not creator", () => {
    const service = createDmsService(createMockCogniteClient({ project: "test-project" }), {
      role: "editor",
      email: "other@test.com",
    });
    const rights = service.getAccessRights(
      makeBlueprintReference({
        externalId: "bp-private",
        name: "Private",
        visibility: "PRIVATE",
        createdBy: { email: "owner@test.com", uid: "owner", role: "editor" },
        accessRights: [],
      })
    );
    expect(rights).toBe("NONE");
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

  it("checks a group again on the next save when its rule list failed", async () => {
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
    const bp = makeBlueprintDefinition({ externalId: "bp-1", ruleGroups: [updatedGroup] });

    const listSpy = vi
      .spyOn(client.instances, "list")
      .mockRejectedValue(Object.assign(new Error("bad request"), { status: 400 }));
    const deleteSpy = vi.spyOn(client.instances, "delete").mockResolvedValue({} as never);

    await internal.syncRulesWithinGroupsBeforeSave("bp-1", bp);
    expect(deleteSpy).not.toHaveBeenCalled();
    // The save itself went through: the post-save baseline must not hide the unchecked group.
    internal.rememberSavedRuleIdsForBlueprint("bp-1", [updatedGroup]);

    const r1Node = ruleNode("r-1", "rg-1");
    const r2Node = ruleNode("r-2", "rg-1");
    listSpy.mockReset().mockResolvedValue({ items: [r1Node, r2Node] } as never);

    await internal.syncRulesWithinGroupsBeforeSave("bp-1", bp);

    expect(listSpy).toHaveBeenCalled();
    expect(deleteSpy).toHaveBeenCalledWith(
      expect.arrayContaining([expect.objectContaining({ externalId: "r-2" })])
    );
  });

  it("checks a group saved with no rules once it has rules again", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client);
    const internal = service as unknown as SyncRulesInternals;

    const emptyGroup: RuleGroup = { id: "rg-1", name: "Group 1", isGlobal: false, rules: [] };
    internal.rememberSavedRuleIdsForBlueprint("bp-1", [emptyGroup]);

    const bp = makeBlueprintDefinition({
      externalId: "bp-1",
      ruleGroups: [{ ...emptyGroup, rules: [makeRule({ id: "r-new", expression: "true" })] }],
    });
    const listSpy = vi
      .spyOn(client.instances, "list")
      .mockResolvedValue({ items: [ruleNode("r-stale", "rg-1")] } as never);
    const deleteSpy = vi.spyOn(client.instances, "delete").mockResolvedValue({} as never);

    await internal.syncRulesWithinGroupsBeforeSave("bp-1", bp);

    expect(listSpy).toHaveBeenCalled();
    expect(deleteSpy).toHaveBeenCalledWith(
      expect.arrayContaining([expect.objectContaining({ externalId: "r-stale" })])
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

  it("leaves an empty group alone when the rule load was incomplete", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client);
    const internal = service as unknown as SyncRulesInternals;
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
    const listSpy = vi.spyOn(client.instances, "list");
    const deleteSpy = vi.spyOn(client.instances, "delete");

    await internal.syncRulesWithinGroupsBeforeSave("bp-1", bp);

    expect(listSpy).not.toHaveBeenCalled();
    expect(deleteSpy).not.toHaveBeenCalled();
  });

  it("reports a rule dropped from a library group as an unconfirmed delete", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client);
    const internal = service as unknown as SyncRulesInternals & {
      unconfirmedDeletesByBlueprintId: Map<string, { ruleIds: Set<string> }>;
    };
    const lib: RuleGroup = {
      id: "rg-lib",
      name: "Library",
      isGlobal: true,
      rules: [makeRule({ id: "r-1", expression: "true" })],
    };
    internal.rememberSavedRuleIdsForBlueprint("bp-1", [lib]);
    internal.unconfirmedDeletesByBlueprintId.set("bp-1", { ruleIds: new Set() });
    const bp = makeBlueprintDefinition({
      externalId: "bp-1",
      ruleGroups: [{ ...lib, rules: [] }],
    });
    const deleteSpy = vi.spyOn(client.instances, "delete");

    await internal.syncRulesWithinGroupsBeforeSave("bp-1", bp);

    expect(deleteSpy).not.toHaveBeenCalled();
    expect(service.getUnconfirmedRuleDeletes("bp-1")).toEqual(["r-1"]);
  });

  it("forgets the rule baseline when a save fails after writing", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);
    vi.spyOn(client.instances, "upsert").mockRejectedValue(
      Object.assign(new Error("bad request"), { status: 400 })
    );
    const service = createDmsService(client);
    const internal = service as unknown as SyncRulesInternals & {
      lastSavedRuleIdsByBlueprintAndGroup: Map<string, Map<string, Set<string>>>;
    };
    const group: RuleGroup = {
      id: "rg-1",
      name: "Group 1",
      isGlobal: false,
      rules: [makeRule({ id: "r-1", expression: "true" })],
    };
    internal.rememberSavedRuleIdsForBlueprint("bp-fail", [group]);

    const bp = makeBlueprintDefinition({
      externalId: "bp-fail",
      ornateShapes: [ornateRect("rect-1")],
      ruleGroups: [group],
    });
    await expect(service.save(bp, { newBlueprint: true })).rejects.toThrow();

    expect(internal.lastSavedRuleIdsByBlueprintAndGroup.has("bp-fail")).toBe(false);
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
});

describe("BlueprintDMSService batched subtree delete", () => {
  type SubtreeInternals = {
    deleteRuleGroupSubtreesBatched: (
      groupIds: string[],
      scopedToBlueprintId?: string
    ) => Promise<void>;
  };

  it("batches rule, binding, and config lists into few requests regardless of rule count", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client);
    const internal = service as unknown as SubtreeInternals;

    const rulesGroup1 = Array.from({ length: 25 }, (_, i) => ruleNode(`rule-1-${i}`, "rg-1"));
    const rulesGroup2 = Array.from({ length: 25 }, (_, i) => ruleNode(`rule-2-${i}`, "rg-2"));
    const bindings = Array.from({ length: 50 }, (_, i) => ({
      instanceType: "node" as const,
      space: BLUEPRINT_SPACE,
      externalId: `binding-${i}`,
    }));
    const configs = [ruleGroupConfigNode("cfg-1", "bp-scope", "rg-1")];

    let listCallCount = 0;
    vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      listCallCount++;
      const reqObj = req as { filter?: { in?: { property: string[] } } };
      const filterProp = reqObj?.filter?.in?.property;
      if (filterProp && filterProp[2] === "ruleGroup") {
        return { items: configs } as never;
      }
      if (filterProp && filterProp[2] === "rule") {
        return { items: bindings } as never;
      }
      return { items: [...rulesGroup1, ...rulesGroup2] } as never;
    });

    const deletedBatches: unknown[][] = [];
    vi.spyOn(client.instances, "delete").mockImplementation(async (items) => {
      deletedBatches.push(items as unknown[]);
      return {} as never;
    });

    await internal.deleteRuleGroupSubtreesBatched(["rg-1", "rg-2"], "bp-scope");

    expect(listCallCount).toBeLessThanOrEqual(4);
    const allDeletedIds = deletedBatches
      .flat()
      .map((item) => (item as { externalId: string }).externalId);
    expect(allDeletedIds).toContain("rg-1");
    expect(allDeletedIds).toContain("rg-2");
    expect(allDeletedIds).toContain("rule-1-0");
    expect(allDeletedIds).toContain("binding-0");
    expect(allDeletedIds).toContain("cfg-1");
  });

  it("scopes config deletions to the provided blueprintId", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client);
    const internal = service as unknown as SubtreeInternals;

    let capturedConfigFilter: unknown;
    vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      const reqObj = req as { filter?: unknown };
      const str = JSON.stringify(reqObj?.filter);
      if (str.includes("BlueprintRuleGroupConfig")) {
        capturedConfigFilter = reqObj.filter;
      }
      return { items: [] } as never;
    });
    vi.spyOn(client.instances, "delete").mockResolvedValue({} as never);

    await internal.deleteRuleGroupSubtreesBatched(["rg-1"], "bp-specific");

    expect(JSON.stringify(capturedConfigFilter)).toContain("bp-specific");
  });

  it("blueprint delete leaves global rule groups untouched", async () => {
    const blueprintId = "bp-with-global-rg";
    const globalRgId = "rg-global-1";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);

    installRetrieveRouter(client, {
      [blueprintId]: deletedBlueprintNode(blueprintId, "BP Global", {
        shapes: [],
      }),
      [globalRgId]: ruleGroupNode(globalRgId, "Global Group", { isGlobal: true }),
    });

    vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      const filterStr = JSON.stringify(req);
      if (filterStr.includes("hasRuleGroup")) {
        return {
          items: [
            {
              instanceType: "edge",
              space: BLUEPRINT_SPACE,
              externalId: "edge-bp-global",
              startNode: { space: BLUEPRINT_SPACE, externalId: blueprintId },
              endNode: { space: BLUEPRINT_SPACE, externalId: globalRgId },
            },
          ],
        } as never;
      }
      return { items: [] } as never;
    });

    const deletedItems: Array<{ externalId: string }> = [];
    vi.spyOn(client.instances, "delete").mockImplementation(async (items) => {
      const arr = items as Array<{ externalId: string }>;
      deletedItems.push(...arr);
      return {} as never;
    });

    const service = createDmsService(client);
    await service.delete(blueprintId);

    const deletedIds = deletedItems.map((d) => d.externalId);
    expect(deletedIds).toContain("edge-bp-global");
    expect(deletedIds).toContain(blueprintId);
    expect(deletedIds).not.toContain(globalRgId);
  });
});

describe("BlueprintDMSService id-only shape lookups and fallback", () => {
  type ShapeLookupInternals = {
    listCanvasShapeRefsByBlueprintRelation: (
      blueprintExternalId: string
    ) => Promise<DirectRelation[]>;
    expandCanvasShapeRefsByParentChain: (roots: DirectRelation[]) => Promise<DirectRelation[]>;
  };

  it("listCanvasShapeRefsByBlueprintRelation uses instances.query and falls back to list on error", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client);
    const internal = service as unknown as ShapeLookupInternals;

    const querySpy = vi.spyOn(client.instances, "query").mockResolvedValueOnce({
      items: {
        shapes: [{ space: BLUEPRINT_SPACE, externalId: "shape-q-1" }],
      },
    } as never);

    const res1 = await internal.listCanvasShapeRefsByBlueprintRelation("bp-1");
    expect(res1).toEqual([{ space: BLUEPRINT_SPACE, externalId: "shape-q-1" }]);
    expect(querySpy).toHaveBeenCalledWith(
      expect.objectContaining({
        select: { shapes: {} },
      })
    );

    querySpy.mockRejectedValueOnce(new Error("500 Server Error"));
    const listSpy = vi.spyOn(client.instances, "list").mockResolvedValueOnce({
      items: [{ space: BLUEPRINT_SPACE, externalId: "shape-list-1" }],
    } as never);

    const res2 = await internal.listCanvasShapeRefsByBlueprintRelation("bp-1");
    expect(res2).toEqual([{ space: BLUEPRINT_SPACE, externalId: "shape-list-1" }]);
    expect(listSpy).toHaveBeenCalled();
  });

  it("expandCanvasShapeRefsByParentChain uses instances.query and falls back to list on error", async () => {
    const client = createMockCogniteClient({ project: "test-project" });
    const service = createDmsService(client);
    const internal = service as unknown as ShapeLookupInternals;

    const rootRef = { space: BLUEPRINT_SPACE, externalId: "shape-root" };

    vi.spyOn(client.instances, "query").mockRejectedValue(new Error("query timeout"));
    vi.spyOn(client.instances, "list").mockResolvedValueOnce({
      items: [{ space: BLUEPRINT_SPACE, externalId: "shape-child-1" }],
    } as never);

    const res = await internal.expandCanvasShapeRefsByParentChain([rootRef]);
    expect(res).toEqual([rootRef, { space: BLUEPRINT_SPACE, externalId: "shape-child-1" }]);
  });
});

describe("BlueprintDMSService delete edge pagination and order", () => {
  it("paginates shape.hasRuleGroup edges and deletes edges before nodes", async () => {
    const blueprintId = "bp-edge-page";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);

    installRetrieveRouter(client, {
      [blueprintId]: deletedBlueprintNode(blueprintId, "BP Edges", {
        shapes: [{ space: BLUEPRINT_SPACE, externalId: "shape-1" }],
      }),
      "rg-1": ruleGroupNode("rg-1", "Local Group", { isGlobal: false }),
    });

    const callOrder: string[] = [];

    let edgePage = 0;
    vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      const str = JSON.stringify(req);
      if (str.includes("SHAPE_HAS_RULE_GROUP_EDGE") || str.includes("shape.hasRuleGroup")) {
        edgePage++;
        if (edgePage === 1) {
          return {
            items: [{ space: BLUEPRINT_SPACE, externalId: "edge-shape-1" }],
            nextCursor: "cursor-page-2",
          } as never;
        }
        return {
          items: [{ space: BLUEPRINT_SPACE, externalId: "edge-shape-2" }],
        } as never;
      }
      if (str.includes("hasRuleGroup")) {
        return {
          items: [
            {
              instanceType: "edge",
              space: BLUEPRINT_SPACE,
              externalId: "edge-bp-rg",
              startNode: { space: BLUEPRINT_SPACE, externalId: blueprintId },
              endNode: { space: BLUEPRINT_SPACE, externalId: "rg-1" },
            },
          ],
        } as never;
      }
      return { items: [] } as never;
    });

    vi.spyOn(client.instances, "delete").mockImplementation(async (items) => {
      const arr = items as Array<{ instanceType?: string; externalId: string }>;
      for (const item of arr) {
        if (item.externalId.startsWith("edge-")) {
          callOrder.push(`edge:${item.externalId}`);
        } else if (item.externalId === "rg-1") {
          callOrder.push("node:rg-1");
        } else if (item.externalId === blueprintId) {
          callOrder.push(`node:${blueprintId}`);
        }
      }
      return {} as never;
    });

    const service = createDmsService(client);
    await service.delete(blueprintId);

    expect(callOrder).toContain("edge:edge-shape-1");
    expect(callOrder).toContain("edge:edge-shape-2");
    expect(callOrder).toContain("edge:edge-bp-rg");

    const edge1Idx = callOrder.indexOf("edge:edge-shape-1");
    const edge2Idx = callOrder.indexOf("edge:edge-shape-2");
    const bpEdgeIdx = callOrder.indexOf("edge:edge-bp-rg");
    const rgNodeIdx = callOrder.indexOf("node:rg-1");
    expect(edge1Idx).toBeLessThan(rgNodeIdx);
    expect(edge2Idx).toBeLessThan(rgNodeIdx);
    expect(bpEdgeIdx).toBeLessThan(rgNodeIdx);
  });

  it("still deletes local rule groups and the blueprint when an edge delete fails", async () => {
    const blueprintId = "bp-edge-fail";
    const client = createMockCogniteClient({ project: "test-project" });
    setupPassiveDmsMocks(client);

    installRetrieveRouter(client, {
      [blueprintId]: deletedBlueprintNode(blueprintId, "BP Edge Fail"),
      "rg-1": ruleGroupNode("rg-1", "Local Group", { isGlobal: false }),
    });

    vi.spyOn(client.instances, "list").mockImplementation(async (req) => {
      const str = JSON.stringify(req);
      if (str.includes("hasRuleGroup") && !str.includes("shape.hasRuleGroup")) {
        return {
          items: [
            {
              instanceType: "edge",
              space: BLUEPRINT_SPACE,
              externalId: "edge-bp-rg",
              startNode: { space: BLUEPRINT_SPACE, externalId: blueprintId },
              endNode: { space: BLUEPRINT_SPACE, externalId: "rg-1" },
            },
          ],
        } as never;
      }
      return { items: [] } as never;
    });

    const deleted: string[] = [];
    vi.spyOn(client.instances, "delete").mockImplementation(async (items) => {
      const arr = items as Array<{ externalId: string }>;
      if (arr.some((item) => item.externalId === "edge-bp-rg")) {
        throw Object.assign(new Error("bad request"), { status: 400 });
      }
      deleted.push(...arr.map((item) => item.externalId));
      return {} as never;
    });

    const service = createDmsService(client);
    await service.delete(blueprintId);

    expect(deleted).toContain("rg-1");
    expect(deleted).toContain(blueprintId);
  });
});

describe("BlueprintDMSService loadShapeRuleGroupAssignments", () => {
  type AssignmentLoader = {
    loadShapeRuleGroupAssignments(
      blueprintProps: { externalId: string; shapeRuleSets?: unknown },
      shapes: { space: string; externalId: string; shapeConfig?: { id?: string } }[],
      ruleGroupIds: string[]
    ): Promise<Record<string, string[]>>;
  };

  const blueprintId = "bp-edges";
  const shapes = Array.from({ length: 450 }, (_, i) => ({
    space: BLUEPRINT_SPACE,
    externalId: `${blueprintId}_shape_s${i}`,
    shapeConfig: { id: `s${i}` },
  }));
  const edgeTo = (shapeIndex: number, ruleGroupId: string) => ({
    instanceType: "edge",
    space: BLUEPRINT_SPACE,
    externalId: `edge-${shapeIndex}-${ruleGroupId}`,
    type: SHAPE_HAS_RULE_GROUP_EDGE,
    startNode: { space: BLUEPRINT_SPACE, externalId: shapes[shapeIndex].externalId },
    endNode: { space: BLUEPRINT_SPACE, externalId: ruleGroupId },
  });

  function setup(edges: ReturnType<typeof edgeTo>[]) {
    const client = createMockCogniteClient({ project: "test-project" });
    // The graph query finds nothing (as when DMS has not indexed the edges yet).
    vi.spyOn(client.instances, "query").mockResolvedValue({ items: { sEdges: [] } } as never);
    const listSpy = vi.spyOn(client.instances, "list").mockImplementation((async (req: {
      filter?: unknown;
      limit?: number;
    }) => {
      const filterText = JSON.stringify(req.filter ?? {});
      const matching = edges.filter((edge) =>
        filterText.includes('"startNode"')
          ? filterText.includes(`"${edge.startNode.externalId}"`)
          : filterText.includes(`"${edge.endNode.externalId}"`)
      );
      return { items: matching.slice(0, req.limit ?? 1000), nextCursor: undefined };
    }) as never);
    const service = createDmsService(client) as unknown as AssignmentLoader;
    return { service, listSpy };
  }

  it("skips the batched edge lists when no shape has a rule group edge", async () => {
    const { service, listSpy } = setup([]);
    const result = await service.loadShapeRuleGroupAssignments(
      { externalId: blueprintId },
      shapes,
      ["rg-1"]
    );
    expect(result).toEqual({});
    expect(listSpy).toHaveBeenCalledTimes(1);
    expect(listSpy.mock.calls[0][0]).toMatchObject({ limit: 1 });
  });

  it("loads edges on every batch, including shapes past the first 400", async () => {
    // Only the third batch of 200 shapes has an edge.
    const { service } = setup([edgeTo(449, "rg-1")]);
    const result = await service.loadShapeRuleGroupAssignments(
      { externalId: blueprintId },
      shapes,
      ["rg-1", "rg-2"]
    );
    expect(result).toEqual({ s449: ["rg-1"] });
  });

  it("lists no edges when the blueprint has no rule groups", async () => {
    const { service, listSpy } = setup([edgeTo(10, "rg-elsewhere")]);
    const result = await service.loadShapeRuleGroupAssignments(
      { externalId: blueprintId },
      shapes,
      []
    );
    expect(result).toEqual({});
    expect(listSpy).not.toHaveBeenCalled();
  });

  it("loads every batch when the existence check fails", async () => {
    const { service, listSpy } = setup([edgeTo(420, "rg-1")]);
    const list = listSpy.getMockImplementation();
    listSpy.mockImplementation(((req: { limit?: number }) => {
      if (req.limit === 1) return Promise.reject(new Error("boom"));
      return list?.(req as never);
    }) as never);
    const result = await service.loadShapeRuleGroupAssignments(
      { externalId: blueprintId },
      shapes,
      ["rg-1"]
    );
    expect(result).toEqual({ s420: ["rg-1"] });
  });
});
