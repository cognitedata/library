import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import { BlueprintInRecentlyDeletedError } from "@/Blueprint/service/cdf-error-utils";
import type { User } from "@/Blueprint/typings";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { ViewReference } from "@/utils/cdf";
import {
  BLUEPRINT_SPACE,
  BLUEPRINT_USER_VIEW,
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

function setup(
  fixture: { nodes?: Record<string, unknown>; blueprints?: unknown[] },
  user: User = ME
) {
  const client = createMockCogniteClient();
  const nodes: Record<string, unknown> = {
    "me@example.com": userNode("me@example.com", "me@example.com"),
    ...fixture.nodes,
  };
  vi.mocked(client.instances.query).mockRejectedValue(new Error("query unavailable in unit test"));
  vi.mocked(client.instances.retrieve).mockImplementation(
    async (req) =>
      ({ items: (req.items ?? []).map((item) => nodes[item.externalId]).filter(Boolean) }) as never
  );
  vi.mocked(client.instances.list).mockImplementation(async (req) => {
    const view = (req.sources?.[0]?.source as { externalId?: string } | undefined)?.externalId;
    if (view === DIGITAL_BLUEPRINT_VIEW.externalId) {
      return { items: fixture.blueprints ?? [] } as never;
    }
    return { items: [] } as never;
  });
  return { client, service: new BlueprintDMSService(client, user) };
}

function upsertOf(client: CogniteClient, externalId: string) {
  const items = vi
    .mocked(client.instances.upsert)
    .mock.calls.flatMap((call) => call[0].items ?? []) as unknown as UpsertedNode[];
  return items.find((item) => item.externalId === externalId);
}

describe("Recently deleted: lists", () => {
  it("lists blueprints whose isArchived is missing or false", async () => {
    const { client, service } = setup({ blueprints: [blueprintNode("bp-1")] });
    const refs = await service.list();
    expect(refs.map((r) => r.externalId)).toEqual(["bp-1"]);
    expect(vi.mocked(client.instances.list).mock.calls[0]?.[0].filter).toEqual({
      or: [
        { not: { exists: { property: IS_ARCHIVED } } },
        { equals: { property: IS_ARCHIVED, value: false } },
      ],
    });
  });

  it("lists Recently deleted with when and by whom under visibility rules", async () => {
    const other = rel("other");
    const { service } = setup({
      blueprints: [
        blueprintNode(
          "bp-mine",
          { visibility: "PRIVATE", isArchived: true, updatedBy: rel("deleter") },
          DELETED_AT
        ),
        blueprintNode("bp-public", { createdBy: other, isArchived: true, updatedBy: other }),
        blueprintNode("bp-private-other", { visibility: "PRIVATE", createdBy: other }),
      ],
      nodes: {
        other: userNode("other", "other@example.com"),
        deleter: userNode("deleter", "deleter@example.com"),
      },
    });
    const refs = await service.listRecentlyDeleted();
    expect(refs.map((r) => r.externalId)).toEqual(["bp-mine", "bp-public"]);
    expect(refs[0]).toMatchObject({
      isArchived: true,
      deletedAt: DELETED_AT,
      deletedBy: expect.objectContaining({ email: "deleter@example.com" }),
    });
  });
});

describe("Recently deleted: Delete and Restore", () => {
  it("Delete writes isArchived true and Restore writes isArchived false", async () => {
    const { client, service } = setup({ nodes: { "bp-1": blueprintNode("bp-1") } });
    await service.setArchived("bp-1", true);
    expect(upsertOf(client, "bp-1")?.sources?.[0]?.properties).toEqual({
      isArchived: true,
      updatedBy: rel("me@example.com"),
    });

    const { client: c2, service: s2 } = setup({
      nodes: { "bp-1": blueprintNode("bp-1", { isArchived: true }) },
    });
    await s2.setArchived("bp-1", false);
    expect(upsertOf(c2, "bp-1")?.sources?.[0]?.properties).toMatchObject({ isArchived: false });
  });

  it("rejects a read-only archive transition", async () => {
    const { client, service } = setup({
      nodes: { bp: blueprintNode("bp", { createdBy: rel("other") }) },
    });
    await expect(service.setArchived("bp", true)).rejects.toThrow("permission");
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
    expect(client.instances.list).not.toHaveBeenCalled();
    const retrievedViews = vi
      .mocked(client.instances.retrieve)
      .mock.calls.map(
        (call) => (call[0].sources?.[0]?.source as { externalId?: string })?.externalId
      );
    expect(retrievedViews).not.toContain(CANVAS_SHAPE_VIEW.externalId);
  });
});
