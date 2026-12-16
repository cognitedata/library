import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import type { User } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { ViewReference } from "@/utils/cdf";
import {
  BLUEPRINT_COMMENT_VIEW,
  BLUEPRINT_COMMENT_VIEW_V4,
  BLUEPRINT_SPACE,
  DIGITAL_BLUEPRINT_VIEW,
} from "@/utils/cdf/blueprint-views";
import type { CogniteClient } from "@cognite/sdk";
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

type Props = Record<string, unknown>;
type Upserted = {
  externalId: string;
  sources?: Array<{ properties: Props }>;
};

const ME: User = { email: "me@example.com", uid: "me", role: "editor" };
const BP = "bp";
const sheetRef = { space: "sp_files", externalId: "pid-001.pdf" };
const rel = (externalId: string) => ({ space: BLUEPRINT_SPACE, externalId });

function node(externalId: string, view: ViewReference, properties: Props) {
  return {
    instanceType: "node" as const,
    externalId,
    space: BLUEPRINT_SPACE,
    createdTime: 1,
    lastUpdatedTime: 1,
    properties: { [view.space]: { [`${view.externalId}/${view.version}`]: properties } },
  };
}

const comment = (id: string, props: Props = {}) =>
  node(id, BLUEPRINT_COMMENT_VIEW_V4, {
    blueprint: rel(BP),
    text: "Hi",
    authorEmail: "a@example.com",
    createdAt: "2026-01-01T00:00:00.000Z",
    resolved: false,
    mentionedEmails: [],
    ...props,
  });

const shape = (id: string, attrs: Props = {}) => ({
  id,
  className: "Rect",
  attrs: { id, ...attrs },
  children: [],
});

const sheet = (id: string, children: unknown[] = []) => ({
  id,
  className: "Group",
  attrs: { id, type: "FILE_URL", fileReference: sheetRef },
  children,
});

const canvas = [
  sheet("sheet-1", [shape("rect-asset", { coreAssetExternalId: "a-1", coreAssetSpace: "sp_a" })]),
  shape("rect-ts", { parentFileId: "sheet-1", coreTimeseriesExternalId: "ts-1" }),
  shape("rect-plain", { parentFileId: "sheet-1" }),
  shape("rect-split", { wrapsFileId: "sheet-1" }),
  shape("rect-attached", { parentAssetShapeId: "rect-plain" }),
  shape("rect-free"),
];

function setup(options: { v4?: boolean; comments?: ReturnType<typeof comment>[] } = {}) {
  const client = createMockCogniteClient();
  const v4 = options.v4 ?? true;
  vi.mocked(client.views.retrieve).mockResolvedValue({
    items: v4 ? [{ ...BLUEPRINT_COMMENT_VIEW_V4 }] : [],
  } as never);
  vi.mocked(client.instances.retrieve).mockResolvedValue({ items: [] } as never);
  vi.mocked(client.instances.upsert).mockResolvedValue({ items: [] } as never);
  const stored = options.comments ?? [];
  vi.mocked(client.instances.list).mockImplementation(async (req) => {
    const view = (req.sources?.[0]?.source as { externalId?: string } | undefined)?.externalId;
    return { items: view === "BlueprintComment" ? stored : [] } as never;
  });
  return { client, service: new BlueprintDMSService(client, ME) };
}

const upserts = (client: CogniteClient) =>
  vi
    .mocked(client.instances.upsert)
    .mock.calls.flatMap((call) => call[0].items ?? []) as unknown as Upserted[];
const propsOf = (client: CogniteClient, id: string) =>
  upserts(client).find((item) => item.externalId === id)?.sources?.[0]?.properties;
const commentLists = (client: CogniteClient) =>
  vi
    .mocked(client.instances.list)
    .mock.calls.filter((call) =>
      JSON.stringify(call[0].sources ?? []).includes("BlueprintComment")
    );

const definition = { name: "Plant", ornateShapes: canvas as never };

describe("backfilling the context of older comments", () => {
  it("saves link, sheet and blueprint name for each kind of comment", async () => {
    const { client, service } = setup({
      comments: [
        comment("c-asset", { shape: rel("rect-asset") }),
        comment("c-ts", { shape: rel("rect-ts") }),
        comment("c-plain", { shape: rel("rect-plain") }),
        comment("c-split", { shape: rel("rect-split") }),
        comment("c-attached", { shape: rel("rect-attached") }),
        comment("c-free", { shape: rel("rect-free") }),
        comment("c-missing", { shape: rel("rect-gone") }),
        comment("c-bp"),
        comment("c-reply", { shape: rel("rect-asset"), parentComment: rel("c-asset") }),
      ],
    });

    await service.backfillCommentContext(BP, definition);

    expect(propsOf(client, "c-asset")).toEqual({
      linkedResourceExternalId: "a-1",
      linkedResourceSpace: "sp_a",
      linkedResourceType: "asset",
      sheetFile: sheetRef,
      blueprintName: "Plant",
    });
    expect(propsOf(client, "c-ts")).toMatchObject({
      linkedResourceExternalId: "ts-1",
      linkedResourceType: "timeseries",
      sheetFile: sheetRef,
      blueprintName: "Plant",
    });
    expect(propsOf(client, "c-plain")).toEqual({ sheetFile: sheetRef, blueprintName: "Plant" });
    expect(propsOf(client, "c-split")).toEqual({ sheetFile: sheetRef, blueprintName: "Plant" });
    expect(propsOf(client, "c-attached")).toEqual({ sheetFile: sheetRef, blueprintName: "Plant" });
    expect(propsOf(client, "c-free")).toEqual({ blueprintName: "Plant" });
    expect(propsOf(client, "c-missing")).toEqual({ blueprintName: "Plant" });
    expect(propsOf(client, "c-bp")).toEqual({ blueprintName: "Plant" });
    expect(propsOf(client, "c-reply")).toMatchObject({
      linkedResourceExternalId: "a-1",
      blueprintName: "Plant",
    });
  });

  it("never writes text, author, status, timestamps or archivedAt, and never a replace", async () => {
    const { client, service } = setup({ comments: [comment("c", { shape: rel("rect-asset") })] });

    await service.backfillCommentContext(BP, definition);

    const written = Object.keys(propsOf(client, "c") ?? {});
    for (const key of ["text", "authorEmail", "resolved", "createdAt", "archivedAt"]) {
      expect(written).not.toContain(key);
    }
    expect(vi.mocked(client.instances.upsert).mock.calls[0][0]).toMatchObject({ replace: false });
  });

  it("skips comments that already carry their context, and writes nothing on a second run", async () => {
    const stored = [
      comment("c-done", { shape: rel("rect-asset"), blueprintName: "Plant" }),
      comment("c-todo", { shape: rel("rect-plain") }),
    ];
    const { client, service } = setup({ comments: stored });

    await service.backfillCommentContext(BP, definition);
    expect(upserts(client).map((item) => item.externalId)).toEqual(["c-todo"]);

    // The data model now answers with the written context.
    stored[1] = comment("c-todo", { shape: rel("rect-plain"), blueprintName: "Plant" });
    await service.backfillCommentContext(BP, definition);
    expect(upserts(client)).toHaveLength(1);
  });

  it("falls back to the saved shapes for a shape the loaded blueprint does not hold", async () => {
    const { client, service } = setup({ comments: [comment("c", { shape: rel("rect-asset") })] });
    vi.mocked(client.instances.retrieve).mockResolvedValue({
      items: [node(BP, DIGITAL_BLUEPRINT_VIEW, { name: "Plant", shapes: [], backgroundFiles: [] })],
    } as never);

    await service.backfillCommentContext(BP, { name: "Plant", ornateShapes: [] });

    expect(propsOf(client, "c")).toMatchObject({ blueprintName: "Plant" });
  });

  it("does nothing, and lists nothing, while BlueprintComment v4 is not deployed", async () => {
    const { client, service } = setup({ v4: false, comments: [comment("c")] });

    await service.backfillCommentContext(BP, definition);

    expect(commentLists(client)).toHaveLength(0);
    expect(client.instances.upsert).not.toHaveBeenCalled();
    expect(BLUEPRINT_COMMENT_VIEW.version).toBe("v3");
  });

  it("retries without the sheet when CDF rejects it, and never throws", async () => {
    const { client, service } = setup({ comments: [comment("c", { shape: rel("rect-plain") })] });
    vi.mocked(client.instances.upsert)
      .mockRejectedValueOnce({ status: 400, message: "sheetFile target not found" })
      .mockResolvedValue({ items: [] } as never);

    await expect(service.backfillCommentContext(BP, definition)).resolves.toBeUndefined();

    const writes = upserts(client);
    expect(writes).toHaveLength(2);
    expect(writes[0].sources?.[0].properties).toHaveProperty("sheetFile");
    expect(writes[1].sources?.[0].properties).toEqual({ blueprintName: "Plant" });
  });

  it("does not throw when the comments cannot be listed", async () => {
    const { client, service } = setup({ comments: [comment("c")] });
    vi.mocked(client.instances.list).mockRejectedValue(new Error("down"));

    await expect(service.backfillCommentContext(BP, definition)).resolves.toBeUndefined();
    expect(client.instances.upsert).not.toHaveBeenCalled();
  });

  it("does not mark a user edit, so Last edited does not move", async () => {
    const { client, service } = setup({ comments: [comment("c", { shape: rel("rect-asset") })] });
    const markUserEdit = vi.spyOn(service, "markUserEdit");

    await service.backfillCommentContext(BP, definition);

    expect(markUserEdit).not.toHaveBeenCalled();
    expect(JSON.stringify(upserts(client))).not.toContain("lastOpened");
    expect(upserts(client).every((item) => item.externalId === "c")).toBe(true);
  });

  it("writes a large number of comments in batches of at most 1000", async () => {
    const many = Array.from({ length: 2500 }, (_, i) => comment(`c-${i}`));
    const { client, service } = setup({ comments: many });

    await service.backfillCommentContext(BP, definition);

    const calls = vi.mocked(client.instances.upsert).mock.calls;
    expect(calls.map((call) => call[0].items.length)).toEqual([1000, 1000, 500]);
  });
});
