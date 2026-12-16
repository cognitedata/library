import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import { BlueprintInRecentlyDeletedError } from "@/Blueprint/service/cdf-error-utils";
import type { User } from "@/Blueprint/typings";
import type { OrnateShapeObject } from "@/ornate/ornate";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { ViewReference } from "@/utils/cdf";
import {
  BLUEPRINT_COMMENT_VIEW,
  BLUEPRINT_COMMENT_VIEW_V4,
  BLUEPRINT_SPACE,
  BLUEPRINT_USER_VIEW,
  CANVAS_SHAPE_VIEW,
  DIGITAL_BLUEPRINT_VIEW,
} from "@/utils/cdf/blueprint-views";
import type { CogniteClient } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";

// Retry wrappers are a static import; run each call once so failures surface immediately.
vi.mock("@/utils/cdf/dms-concurrency", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/dms-concurrency")>();
  return {
    ...actual,
    withDmsRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
    withDmsLeafRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
  };
});

type Props = Record<string, unknown>;
type UpsertedNode = {
  externalId: string;
  sources?: Array<{ source: { externalId: string; version: string }; properties: Props }>;
};

const ME: User = {
  email: "me@example.com",
  uid: "me",
  cdfUserExternalId: "me@example.com",
  role: "editor",
};
const IS_ARCHIVED = [BLUEPRINT_SPACE, "DigitalBlueprint/v3", "isArchived"];
const DELETED_AT = 1_765_000_000_000;
const sheetRef = { space: "sp_files", externalId: "pid-001.pdf" };
const rel = (externalId: string) => ({ space: BLUEPRINT_SPACE, externalId });

function node(externalId: string, view: ViewReference, properties: Props, lastUpdatedTime = 1) {
  return {
    instanceType: "node" as const,
    externalId,
    space: BLUEPRINT_SPACE,
    createdTime: 1,
    lastUpdatedTime,
    properties: { [view.space]: { [`${view.externalId}/${view.version}`]: properties } },
  };
}

function blueprintNode(id: string, props: Props = {}, lastUpdatedTime?: number) {
  return node(
    id,
    DIGITAL_BLUEPRINT_VIEW,
    {
      name: "Plant",
      lastOpened: "2026-01-01T00:00:00.000Z",
      visibility: "PUBLIC",
      createdBy: rel("me@example.com"),
      shapes: [],
      smartTags: [],
      backgroundFiles: [],
      accessRights: [],
      ...props,
    },
    lastUpdatedTime
  );
}

const userNode = (id: string, email: string) => node(id, BLUEPRINT_USER_VIEW, { email });

function commentNode(id: string, blueprintId: string, view: ViewReference, props: Props = {}) {
  return node(id, view, {
    blueprint: rel(blueprintId),
    text: "Hi",
    authorEmail: "a@example.com",
    createdAt: "2026-01-01T00:00:00.000Z",
    resolved: false,
    mentionedEmails: [],
    ...props,
  });
}

function canvasShapeNode(blueprintId: string, ornateId: string, attrs: Props, columns: Props = {}) {
  return node(`${blueprintId}_shape_${ornateId}`, CANVAS_SHAPE_VIEW, {
    blueprint: rel(blueprintId),
    shapeType: "RECT",
    className: "Rect",
    x: 0,
    y: 0,
    shapeConfig: {
      id: ornateId,
      className: "Rect",
      attrs: { id: ornateId, ...attrs },
      children: [],
    },
    ...columns,
  });
}

function commentMatches(comment: ReturnType<typeof commentNode>, filterText: string): boolean {
  const props = Object.values(Object.values(comment.properties)[0])[0] as Props;
  if (!filterText.includes(`"${(props.blueprint as { externalId: string }).externalId}"`)) {
    return false;
  }
  if (!filterText.includes('"in"')) return true;
  const shape = (props.shape as { externalId?: string } | undefined)?.externalId;
  return shape !== undefined && filterText.includes(`"${shape}"`);
}

type Fixture = {
  v4?: boolean;
  nodes?: Record<string, unknown>;
  blueprints?: unknown[];
  comments?: ReturnType<typeof commentNode>[];
  canvasShapes?: unknown[];
  failCommentList?: boolean;
};

function setup(fixture: Fixture, user: User = ME) {
  const client = createMockCogniteClient();
  const nodes: Record<string, unknown> = {
    "me@example.com": userNode("me@example.com", "me@example.com"),
    ...fixture.nodes,
  };
  vi.mocked(client.views.retrieve).mockResolvedValue({
    items: fixture.v4 ? [{ ...BLUEPRINT_COMMENT_VIEW_V4 }] : [],
  } as never);
  vi.mocked(client.instances.query).mockRejectedValue(new Error("query unavailable in unit test"));
  vi.mocked(client.instances.retrieve).mockImplementation(
    async (req) =>
      ({ items: (req.items ?? []).map((item) => nodes[item.externalId]).filter(Boolean) }) as never
  );
  vi.mocked(client.instances.list).mockImplementation(async (req) => {
    const view = (req.sources?.[0]?.source as { externalId?: string } | undefined)?.externalId;
    const filterText = JSON.stringify(req.filter ?? {});
    if (view === DIGITAL_BLUEPRINT_VIEW.externalId) {
      return { items: fixture.blueprints ?? [] } as never;
    }
    if (view === "BlueprintComment") {
      if (fixture.failCommentList) throw new Error("comment list failed");
      return {
        items: (fixture.comments ?? []).filter((c) => commentMatches(c, filterText)),
      } as never;
    }
    if (view === CANVAS_SHAPE_VIEW.externalId) {
      return { items: fixture.canvasShapes ?? [] } as never;
    }
    return { items: [] } as never;
  });
  return { client, service: new BlueprintDMSService(client, user) };
}

function upserted(client: CogniteClient): UpsertedNode[] {
  return vi
    .mocked(client.instances.upsert)
    .mock.calls.flatMap((call) => call[0].items ?? []) as unknown as UpsertedNode[];
}

function upsertOf(client: CogniteClient, externalId: string) {
  return upserted(client).find((item) => item.externalId === externalId);
}

function deletedIds(client: CogniteClient): string[] {
  return vi
    .mocked(client.instances.delete)
    .mock.calls.flatMap((call) => (call[0] ?? []) as Array<{ externalId: string }>)
    .map((item) => item.externalId);
}

function commentLists(client: CogniteClient) {
  return vi
    .mocked(client.instances.list)
    .mock.calls.map((call) => call[0])
    .filter((req) => JSON.stringify(req.sources ?? []).includes("BlueprintComment"));
}

describe("Recently deleted: lists", () => {
  it("lists blueprints whose isArchived is missing or false", async () => {
    const { client, service } = setup({ blueprints: [blueprintNode("bp-1")] });

    const refs = await service.list();

    expect(refs.map((r) => r.externalId)).toEqual(["bp-1"]);
    expect(refs[0]?.isArchived).toBeUndefined();
    expect(vi.mocked(client.instances.list).mock.calls[0]?.[0].filter).toEqual({
      or: [
        { not: { exists: { property: IS_ARCHIVED } } },
        { equals: { property: IS_ARCHIVED, value: false } },
      ],
    });
  });

  it("lists Recently deleted with when and by whom, under the main list's visibility rules", async () => {
    const other = rel("other");
    const { client, service } = setup({
      blueprints: [
        blueprintNode(
          "bp-mine",
          { visibility: "PRIVATE", isArchived: true, updatedBy: rel("deleter") },
          DELETED_AT
        ),
        blueprintNode("bp-public", { createdBy: other, isArchived: true, updatedBy: other }),
        blueprintNode("bp-private-other", { visibility: "PRIVATE", createdBy: other }),
        blueprintNode("bp-protected-other", { visibility: "PROTECTED", createdBy: other }),
      ],
      nodes: {
        other: userNode("other", "other@example.com"),
        deleter: userNode("deleter", "deleter@example.com"),
      },
    });

    const refs = await service.listRecentlyDeleted();

    expect(vi.mocked(client.instances.list).mock.calls[0]?.[0].filter).toEqual({
      equals: { property: IS_ARCHIVED, value: true },
    });
    expect(refs.map((r) => r.externalId)).toEqual(["bp-mine", "bp-public"]);
    expect(refs[0]).toMatchObject({
      isArchived: true,
      deletedAt: DELETED_AT,
      deletedBy: expect.objectContaining({ email: "deleter@example.com" }),
    });
  });

  it("shows a superuser every deleted blueprint", async () => {
    const { service } = setup(
      {
        blueprints: [
          blueprintNode("bp-private-other", { visibility: "PRIVATE", createdBy: rel("other") }),
        ],
      },
      { ...ME, role: "superuser" }
    );

    expect((await service.listRecentlyDeleted()).map((r) => r.externalId)).toEqual([
      "bp-private-other",
    ]);
  });
});

describe("Recently deleted: Delete and Restore", () => {
  it("Delete writes only isArchived and updatedBy on the blueprint node", async () => {
    const { client, service } = setup({ nodes: { "bp-1": blueprintNode("bp-1") } });

    await service.setArchived("bp-1", true);

    const root = upsertOf(client, "bp-1");
    expect(root?.sources?.[0]?.source).toMatchObject({
      externalId: "DigitalBlueprint",
      version: "v3",
    });
    expect(root?.sources?.[0]?.properties).toEqual({
      isArchived: true,
      updatedBy: rel("me@example.com"),
    });
  });

  it("Restore writes isArchived false", async () => {
    const { client, service } = setup({
      nodes: { "bp-1": blueprintNode("bp-1", { isArchived: true }) },
    });

    await service.setArchived("bp-1", false);

    expect(upsertOf(client, "bp-1")?.sources?.[0]?.properties).toMatchObject({ isArchived: false });
  });

  it.each([true, false])("rejects a read-only archive transition (%s)", async (archived) => {
    const { client, service } = setup({
      nodes: { bp: blueprintNode("bp", { createdBy: rel("other") }) },
    });
    await expect(service.setArchived("bp", archived)).rejects.toThrow("permission");
    expect(client.instances.upsert).not.toHaveBeenCalled();
  });
});

describe("Recently deleted: opening a deleted blueprint", () => {
  it("rejects a stale editor's save before reconciliation can change the deleted blueprint", async () => {
    const { client, service } = setup({ nodes: { bp: blueprintNode("bp", { isArchived: true }) } });
    await expect(service.save(makeBlueprintDefinition({ externalId: "bp" }))).rejects.toThrow(
      "Recently deleted"
    );
    expect(client.instances.delete).not.toHaveBeenCalled();
    expect(client.instances.upsert).not.toHaveBeenCalled();
  });

  it("fails before any of its canvas is read", async () => {
    const { client, service } = setup({
      nodes: {
        "bp-del": blueprintNode(
          "bp-del",
          { isArchived: true, updatedBy: rel("deleter"), shapes: [rel("bp-del_shape_r")] },
          DELETED_AT
        ),
        deleter: userNode("deleter", "deleter@example.com"),
      },
    });

    const error = await service.loadCanvasPhase("bp-del").catch((e: unknown) => e);

    expect(error).toBeInstanceOf(BlueprintInRecentlyDeletedError);
    expect((error as BlueprintInRecentlyDeletedError).blueprint).toMatchObject({
      externalId: "bp-del",
      name: "Plant",
      isArchived: true,
      deletedAt: DELETED_AT,
      deletedBy: expect.objectContaining({ email: "deleter@example.com" }),
      createdBy: expect.objectContaining({ email: "me@example.com" }),
    });
    expect(client.instances.list).not.toHaveBeenCalled();
    const retrievedViews = vi
      .mocked(client.instances.retrieve)
      .mock.calls.map(
        (call) => (call[0].sources?.[0]?.source as { externalId?: string })?.externalId
      );
    expect(retrievedViews).not.toContain(CANVAS_SHAPE_VIEW.externalId);
    await expect(service.load("bp-del")).rejects.toBeInstanceOf(BlueprintInRecentlyDeletedError);
  });
});

describe("Recently deleted: getArchivedState", () => {
  function retrievedSources(client: CogniteClient): string[] {
    return vi
      .mocked(client.instances.retrieve)
      .mock.calls.map(
        (call) =>
          (call[0].sources?.[0]?.source as { externalId?: string } | undefined)?.externalId ?? ""
      );
  }

  it("says true, with the deleted info, for a blueprint whose isArchived is true", async () => {
    const { service } = setup({
      nodes: {
        bp: blueprintNode("bp", { isArchived: true, updatedBy: rel("deleter") }, DELETED_AT),
        deleter: userNode("deleter", "deleter@example.com"),
      },
    });

    const state = await service.getArchivedState("bp");

    expect(state).toMatchObject({
      archived: true,
      blueprint: {
        externalId: "bp",
        name: "Plant",
        isArchived: true,
        deletedAt: DELETED_AT,
        deletedBy: expect.objectContaining({ email: "deleter@example.com" }),
      },
    });
  });

  it("says false when isArchived is false", async () => {
    const { service } = setup({ nodes: { bp: blueprintNode("bp", { isArchived: false }) } });
    await expect(service.getArchivedState("bp")).resolves.toEqual({ archived: false });
  });

  it("says false when isArchived is missing (a blueprint saved before Delete existed)", async () => {
    const { service } = setup({ nodes: { bp: blueprintNode("bp") } });
    await expect(service.getArchivedState("bp")).resolves.toEqual({ archived: false });
  });

  it("says false when the node does not exist yet", async () => {
    const { service } = setup({});
    await expect(service.getArchivedState("brand-new")).resolves.toEqual({ archived: false });
  });

  it("reads only the blueprint's root node, never its canvas, rules or comments", async () => {
    const { client, service } = setup({
      nodes: { bp: blueprintNode("bp", { isArchived: true, shapes: [rel("bp_shape_r")] }) },
    });

    await service.getArchivedState("bp");

    expect(vi.mocked(client.instances.retrieve).mock.calls[0]?.[0].items).toEqual([
      { externalId: "bp", space: BLUEPRINT_SPACE, instanceType: "node" },
    ]);
    // The deleted info names the people involved; nothing else is read.
    for (const view of retrievedSources(client)) {
      expect([DIGITAL_BLUEPRINT_VIEW.externalId, BLUEPRINT_USER_VIEW.externalId]).toContain(view);
    }
    expect(client.instances.list).not.toHaveBeenCalled();
    expect(client.instances.query).not.toHaveBeenCalled();
  });

  it("passes a read failure on, so the caller can open the page and report it", async () => {
    const { client, service } = setup({});
    vi.mocked(client.instances.retrieve).mockRejectedValue(new Error("network down"));
    await expect(service.getArchivedState("bp")).rejects.toThrow("network down");
  });
});

describe("comments while BlueprintComment v4 is not deployed", () => {
  it("reads and writes through v3 exactly as before", async () => {
    const { client, service } = setup({
      nodes: { bp: blueprintNode("bp") },
      comments: [commentNode("c-1", "bp", BLUEPRINT_COMMENT_VIEW, { shape: rel("rect-1") })],
    });

    const comments = await service.loadCommentsForShape("bp", "rect-1");
    await service.saveBlueprintComment({
      blueprintExternalId: "bp",
      shapeId: "rect-1",
      parentCommentExternalId: null,
      text: "New",
      authorEmail: "me@example.com",
      mentionedEmails: [],
      anchor: { linkedResource: { externalId: "a", type: "asset" }, sheetFile: sheetRef },
    });

    expect(comments.map((c) => c.externalId)).toEqual(["c-1"]);
    expect(comments[0]?.linkedResourceExternalId).toBeUndefined();
    const listReq = commentLists(client)[0];
    expect(listReq?.sources?.[0]?.source).toMatchObject({ version: "v3" });
    expect(JSON.stringify(listReq?.filter)).toContain("BlueprintComment/v3");
    const written = upserted(client).at(-1);
    expect(written?.sources?.[0]?.source).toMatchObject({ version: "v3" });
    expect(Object.keys(written?.sources?.[0]?.properties ?? {}).sort()).toEqual([
      "authorEmail",
      "blueprint",
      "createdAt",
      "mentionedEmails",
      "resolved",
      "shape",
      "text",
    ]);
  });
});

describe("comments with BlueprintComment v4", () => {
  const anchor = {
    linkedResource: { externalId: "ts-1", space: "sp_ts", type: "timeseries" as const },
    sheetFile: sheetRef,
  };
  const newComment = (shapeId: string | null) => ({
    blueprintExternalId: "bp",
    shapeId,
    parentCommentExternalId: null,
    text: "New",
    authorEmail: "me@example.com",
    mentionedEmails: [],
    anchor,
  });

  it("reads through v4 with the new fields, and hides comments kept from a deleted blueprint", async () => {
    const { client, service } = setup({
      v4: true,
      comments: [
        commentNode("c-open", "bp", BLUEPRINT_COMMENT_VIEW_V4, {
          shape: rel("rect-1"),
          linkedResourceExternalId: "asset-1",
          linkedResourceSpace: "sp_assets",
          linkedResourceType: "asset",
          blueprintName: "Plant",
          sheetFile: sheetRef,
        }),
        commentNode("c-archived", "bp", BLUEPRINT_COMMENT_VIEW_V4, {
          archivedAt: "2026-02-01T00:00:00.000Z",
        }),
      ],
    });

    const roots = await service.loadNonResolvedRootCommentsForBlueprint("bp");

    expect(roots.map((c) => c.externalId)).toEqual(["c-open"]);
    expect(roots[0]).toMatchObject({
      linkedResourceExternalId: "asset-1",
      linkedResourceSpace: "sp_assets",
      linkedResourceType: "asset",
      blueprintName: "Plant",
      sheetFile: sheetRef,
    });
    expect(commentLists(client)[0]?.sources?.[0]?.source).toMatchObject({ version: "v4" });
  });

  it("stores a new comment's linked resource, sheet and blueprint name", async () => {
    const { client, service } = setup({ v4: true, nodes: { bp: blueprintNode("bp") } });

    const id = await service.saveBlueprintComment(newComment("rect-1"));

    const written = upsertOf(client, id);
    expect(written?.sources?.[0]?.source).toMatchObject({ version: "v4" });
    expect(written?.sources?.[0]?.properties).toMatchObject({
      text: "New",
      shape: rel("rect-1"),
      linkedResourceExternalId: "ts-1",
      linkedResourceSpace: "sp_ts",
      linkedResourceType: "timeseries",
      sheetFile: sheetRef,
      blueprintName: "Plant",
    });
  });

  it("stores only the blueprint name on a blueprint-level comment", async () => {
    const { client, service } = setup({ v4: true, nodes: { bp: blueprintNode("bp") } });

    const id = await service.saveBlueprintComment(newComment(null));

    const properties = upsertOf(client, id)?.sources?.[0]?.properties ?? {};
    expect(properties.blueprintName).toBe("Plant");
    expect(properties).not.toHaveProperty("linkedResourceExternalId");
    expect(properties).not.toHaveProperty("sheetFile");
  });

  it("saves the comment without its context when DMS rejects the context", async () => {
    const { client, service } = setup({ v4: true, nodes: { bp: blueprintNode("bp") } });
    vi.mocked(client.instances.upsert)
      .mockRejectedValueOnce({ status: 400, message: "sheetFile target not found" })
      .mockResolvedValue({ items: [] } as never);

    const id = await service.saveBlueprintComment(newComment("rect-1"));

    const writes = upserted(client).filter((item) => item.externalId === id);
    expect(writes).toHaveLength(2);
    expect(writes[1]?.sources?.[0]?.properties).not.toHaveProperty("sheetFile");
    expect(writes[1]?.sources?.[0]?.properties).toMatchObject({ text: "New" });
  });

  it("does not retry other failures without the context", async () => {
    const { client, service } = setup({ v4: true, nodes: { bp: blueprintNode("bp") } });
    vi.mocked(client.instances.upsert).mockRejectedValue({ status: 503, message: "unavailable" });

    await expect(service.saveBlueprintComment(newComment("rect-1"))).rejects.toMatchObject({
      status: 503,
    });
    expect(client.instances.upsert).toHaveBeenCalledTimes(1);
  });

  it("resolves threads through v4", async () => {
    const { client, service } = setup({ v4: true });

    await service.resolveBlueprintCommentRoot("c-1");

    expect(upsertOf(client, "c-1")?.sources?.[0]).toMatchObject({
      source: { version: "v4" },
      properties: { resolved: true },
    });
  });
});

describe("deleting shapes keeps their comments findable", () => {
  const bp = "bp-s";
  const sheet = {
    className: "Group",
    attrs: { id: "sheet-1", type: "FILE_URL", fileReference: sheetRef },
    children: [],
  } as unknown as OrnateShapeObject;
  const rect = {
    className: "Rect",
    attrs: {
      id: "rect-1",
      type: "RECT",
      parentFileId: "sheet-1",
      coreAssetExternalId: "asset-1",
      coreAssetSpace: "sp_assets",
    },
    children: [],
  } as unknown as OrnateShapeObject;
  const definition = (ornateShapes: OrnateShapeObject[]) =>
    makeBlueprintDefinition({
      externalId: bp,
      name: "Plant",
      createdBy: ME,
      ornateShapes,
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
    });
  const fixture = (extra: Fixture = {}): Fixture => ({
    v4: true,
    comments: [
      commentNode("c-1", bp, BLUEPRINT_COMMENT_VIEW_V4, { shape: rel("rect-1") }),
      commentNode("c-2", bp, BLUEPRINT_COMMENT_VIEW_V4, { shape: rel("sheet-1") }),
    ],
    canvasShapes: [
      canvasShapeNode(bp, "sheet-1", { type: "FILE_URL" }),
      canvasShapeNode(bp, "rect-1", { parentFileId: "sheet-1" }),
    ],
    ...extra,
  });

  async function saveThenDeleteRect(f: Fixture) {
    const { client, service } = setup(f);
    await service.save(definition([sheet, rect]), { forceFullSave: true });
    vi.mocked(client.instances.upsert).mockClear();
    vi.mocked(client.instances.delete).mockClear();
    vi.mocked(client.instances.list).mockClear();
    await service.save(definition([sheet]), { forceFullSave: true });
    return client;
  }

  it("stamps a deleted shape's comments with its link and sheet before deleting the shape node", async () => {
    const client = await saveThenDeleteRect(fixture());

    const stamp = upsertOf(client, "c-1");
    expect(stamp?.sources?.[0]?.source).toMatchObject({
      externalId: "BlueprintComment",
      version: "v4",
    });
    expect(stamp?.sources?.[0]?.properties).toEqual({
      linkedResourceExternalId: "asset-1",
      linkedResourceSpace: "sp_assets",
      linkedResourceType: "asset",
      sheetFile: sheetRef,
    });
    expect(upsertOf(client, "c-2")).toBeUndefined();
    expect(deletedIds(client)).toContain(`${bp}_shape_rect-1`);
    expect(deletedIds(client)).not.toContain("c-1");
    const upsertIndex = upserted(client).findIndex((item) => item.externalId === "c-1");
    const stampOrder = vi.mocked(client.instances.upsert).mock.invocationCallOrder[upsertIndex];
    const deleteOrder = vi.mocked(client.instances.delete).mock.invocationCallOrder[0];
    expect(stampOrder).toBeLessThan(deleteOrder ?? 0);
  });

  it("neither queries nor stamps comments without BlueprintComment v4", async () => {
    const client = await saveThenDeleteRect(fixture({ v4: false }));

    expect(commentLists(client)).toEqual([]);
    expect(upsertOf(client, "c-1")).toBeUndefined();
    expect(deletedIds(client)).toContain(`${bp}_shape_rect-1`);
  });

  it("never blocks the save when the comments can't be read", async () => {
    const client = await saveThenDeleteRect(fixture({ failCommentList: true }));

    expect(deletedIds(client)).toContain(`${bp}_shape_rect-1`);
  });

  it("never blocks the save when the stamp is refused", async () => {
    const { client, service } = setup(fixture());
    await service.save(definition([sheet, rect]), { forceFullSave: true });
    vi.mocked(client.instances.delete).mockClear();
    vi.mocked(client.instances.upsert).mockImplementation(async (req) => {
      if (req.items?.some((item) => item.externalId === "c-1")) {
        throw { status: 400, message: "refused" };
      }
      return { items: [] } as never;
    });

    await expect(service.save(definition([sheet]), { forceFullSave: true })).resolves.toBeDefined();
    expect(deletedIds(client)).toContain(`${bp}_shape_rect-1`);
  });

  it("reads the shapes being deleted when the save has no remembered shape tree", async () => {
    const deletedRect = canvasShapeNode(
      bp,
      "rect-1",
      { parentFileId: "sheet-1", coreAssetSpace: "sp_assets" },
      { coreAssetExternalId: "asset-1" }
    );
    const { client, service } = setup(fixture({ nodes: { [`${bp}_shape_rect-1`]: deletedRect } }));

    await service.save(definition([sheet]), { forceFullSave: true });

    expect(upsertOf(client, "c-1")?.sources?.[0]?.properties).toEqual({
      linkedResourceExternalId: "asset-1",
      linkedResourceSpace: "sp_assets",
      linkedResourceType: "asset",
      sheetFile: sheetRef,
    });
    expect(deletedIds(client)).toContain(`${bp}_shape_rect-1`);
  });
});

describe("Delete permanently keeps the blueprint's comments", () => {
  const bp = "bp-p";
  const shapes = [
    canvasShapeNode(
      bp,
      "sheet-1",
      { type: "FILE_URL" },
      { shapeType: "FILE_URL", fileReference: sheetRef }
    ),
    canvasShapeNode(
      bp,
      "rect-1",
      { parentFileId: "sheet-1", coreAssetSpace: "sp_assets" },
      { coreAssetExternalId: "asset-1" }
    ),
  ];
  const fixture = (extra: Fixture = {}): Fixture => ({
    v4: true,
    nodes: {
      [bp]: blueprintNode(bp, {
        name: "Plant P",
        isArchived: true,
        shapes: [rel(`${bp}_shape_sheet-1`), rel(`${bp}_shape_rect-1`)],
      }),
      [`${bp}_shape_sheet-1`]: shapes[0],
      [`${bp}_shape_rect-1`]: shapes[1],
    },
    canvasShapes: shapes,
    comments: [
      commentNode("c-1", bp, BLUEPRINT_COMMENT_VIEW_V4, { shape: rel("rect-1") }),
      commentNode("c-2", bp, BLUEPRINT_COMMENT_VIEW_V4),
    ],
    ...extra,
  });

  it("stamps every comment with archivedAt, the blueprint name and its shape's link and sheet", async () => {
    const { client, service } = setup(fixture());

    await service.delete(bp);

    expect(deletedIds(client)).toEqual(expect.arrayContaining([bp, `${bp}_shape_rect-1`]));
    expect(deletedIds(client)).not.toContain("c-1");
    expect(deletedIds(client)).not.toContain("c-2");
    const isoTime = expect.stringMatching(/^\d{4}-\d{2}-\d{2}T/);
    expect(upsertOf(client, "c-1")?.sources?.[0]?.properties).toEqual({
      linkedResourceExternalId: "asset-1",
      linkedResourceSpace: "sp_assets",
      linkedResourceType: "asset",
      sheetFile: sheetRef,
      blueprintName: "Plant P",
      archivedAt: isoTime,
    });
    expect(upsertOf(client, "c-2")?.sources?.[0]?.properties).toEqual({
      blueprintName: "Plant P",
      archivedAt: isoTime,
    });
  });

  it("keeps the comments unstamped without BlueprintComment v4", async () => {
    const { client, service } = setup(fixture({ v4: false }));

    await service.delete(bp);

    expect(deletedIds(client)).toContain(bp);
    expect(deletedIds(client)).not.toContain("c-1");
    expect(upsertOf(client, "c-1")).toBeUndefined();
  });

  it("rejects permanent deletion by a non-owner before touching comments or shapes", async () => {
    const { client, service } = setup(fixture(), { email: "other@example.com", role: "editor" });
    await expect(service.delete(bp)).rejects.toThrow("owner or a superuser");
    expect(client.instances.delete).not.toHaveBeenCalled();
    expect(client.instances.upsert).not.toHaveBeenCalled();
  });

  it("rejects a stale purge after the blueprint was restored", async () => {
    const { client, service } = setup({ nodes: { [bp]: blueprintNode(bp) } });
    await expect(service.delete(bp)).rejects.toThrow("Recently deleted");
    expect(client.instances.delete).not.toHaveBeenCalled();
  });

  it("discards a non-archived blueprint when discardFailedCopy is set", async () => {
    const { client, service } = setup({ nodes: { [bp]: blueprintNode(bp) } });
    await service.delete(bp, { discardFailedCopy: true });
    expect(deletedIds(client)).toContain(bp);
  });

  it("still deletes the blueprint when stamping fails", async () => {
    const { client, service } = setup(fixture());
    vi.mocked(client.instances.upsert).mockRejectedValue({ status: 500, message: "down" });

    await service.delete(bp);

    expect(deletedIds(client)).toContain(bp);
  });
});
