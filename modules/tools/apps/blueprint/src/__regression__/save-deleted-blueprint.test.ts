import { BlueprintArchivedSaveError } from "@/Blueprint/service/cdf-error-utils";
import { FakeDms, viewKey } from "@/test-utils/fake-dms";
import { BP, makeService, richBlueprint } from "@/test-utils/save-fixtures";
import { DIGITAL_BLUEPRINT_VIEW } from "@/utils/cdf/blueprint-views";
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
 * REGRESSION: nothing may write to a blueprint in Recently deleted (it moves "deleted at/by"),
 * and a save must never bring a permanently deleted blueprint back from an editor left open.
 */

const rootKey = `sp_blueprint_datamodel:${BP}`;
const rootProps = (fake: FakeDms) =>
  fake.store.get(rootKey)?.views[viewKey(DIGITAL_BLUEPRINT_VIEW)];

function failRootRead(fake: FakeDms, error: Error) {
  const retrieve = fake.client.instances.retrieve as unknown as ReturnType<typeof vi.fn>;
  const real = retrieve.getMockImplementation() as (req: unknown) => Promise<unknown>;
  retrieve.mockImplementation(
    async (req: { sources?: Array<{ source: { externalId: string } }> }) => {
      if (req.sources?.[0]?.source.externalId === "DigitalBlueprint") throw error;
      return real(req);
    }
  );
  return () => retrieve.mockImplementation(real);
}

describe("saving into a deleted blueprint", () => {
  let fake: FakeDms;
  beforeEach(() => {
    fake = new FakeDms();
  });

  it("refuses with a dedicated error and writes nothing while the blueprint is in Recently deleted", async () => {
    const editor = makeService(fake);
    const def = richBlueprint();
    await editor.save(def, { userEdit: true });
    await makeService(fake).setArchived(BP, true);
    fake.resetLogs();

    const refused = await editor
      .save({ ...def, name: "edited after delete" }, { userEdit: true })
      .catch((error: unknown) => error);

    expect(refused).toBeInstanceOf(BlueprintArchivedSaveError);
    expect((refused as BlueprintArchivedSaveError).removedForGood).toBe(false);
    expect((refused as BlueprintArchivedSaveError).message).toBe(
      "This blueprint was moved to Recently deleted. Your changes are not saved."
    );
    expect(fake.upsertedBlueprintItems()).toEqual([]);
    expect(fake.deletes).toEqual([]);
    expect(rootProps(fake)?.isArchived).toBe(true);
  });

  it("does not create the blueprint again after it was deleted permanently", async () => {
    const editor = makeService(fake);
    const def = richBlueprint();
    await editor.save(def, { userEdit: true });
    const { definition } = await editor.load(BP);
    fake.store.delete(rootKey);
    fake.resetLogs();

    const refused = await editor
      .save({ ...definition, name: "Stale copy" }, { userEdit: true })
      .catch((error: unknown) => error);

    expect(refused).toBeInstanceOf(BlueprintArchivedSaveError);
    expect((refused as BlueprintArchivedSaveError).removedForGood).toBe(true);
    expect(fake.upsertedItems()).toEqual([]);
    expect(fake.store.has(rootKey)).toBe(false);
  });

  it("still creates a new blueprint on its first save, with or without newBlueprint", async () => {
    await makeService(fake).save(richBlueprint(), { userEdit: true });
    expect(fake.store.has(rootKey)).toBe(true);

    const copy = new FakeDms();
    await makeService(copy).save(richBlueprint(), { userEdit: true, newBlueprint: true });
    expect(copy.store.has(rootKey)).toBe(true);
  });

  it("waits for a retry instead of guessing when the existence check fails", async () => {
    const editor = makeService(fake);
    const def = richBlueprint();
    await editor.save(def, { userEdit: true });
    await makeService(fake).setArchived(BP, true);
    fake.resetLogs();
    const restoreRead = failRootRead(fake, Object.assign(new Error("busy"), { status: 503 }));

    await expect(editor.save({ ...def, name: "edit" }, { userEdit: true })).rejects.toMatchObject({
      status: 503,
    });
    expect(fake.upsertedItems()).toEqual([]);
    expect(rootProps(fake)?.name).toBe("Save round trip");

    restoreRead();
    await expect(editor.save({ ...def, name: "edit" }, { userEdit: true })).rejects.toBeInstanceOf(
      BlueprintArchivedSaveError
    );
  });

  it("does not rewrite createdBy of an existing blueprint when the existence check fails", async () => {
    const editor = makeService(fake);
    const def = richBlueprint();
    await editor.save(def, { userEdit: true });
    const restoreRead = failRootRead(fake, Object.assign(new Error("slow down"), { status: 429 }));
    fake.resetLogs();

    await expect(editor.save({ ...def, name: "edit" }, { userEdit: true })).rejects.toBeDefined();

    expect(
      fake
        .upsertedBlueprintItems()
        .some((item) => item.sources?.some((source) => "createdBy" in source.properties))
    ).toBe(false);
    restoreRead();
  });
});

describe("other writers refuse a blueprint in Recently deleted", () => {
  let fake: FakeDms;
  beforeEach(async () => {
    fake = new FakeDms();
    await makeService(fake).save(richBlueprint(), { userEdit: true });
    await makeService(fake).setArchived(BP, true);
    fake.resetLogs();
  });

  const refusals: Array<[string, (fake: FakeDms) => Promise<unknown>]> = [
    ["rename", (f) => makeService(f).renameBlueprint(BP, "renamed while deleted")],
    ["share", (f) => makeService(f).updateAccess(BP, [], "PRIVATE")],
    [
      "comment",
      (f) =>
        makeService(f).saveBlueprintComment({
          blueprintExternalId: BP,
          shapeId: null,
          parentCommentExternalId: null,
          text: "hello",
          authorEmail: "a@b.c",
          mentionedEmails: [],
        }),
    ],
    ["rule group import", (f) => makeService(f).importRuleGroupToBlueprint(BP, "rg-x", 0, [])],
    [
      "rule bundle import",
      (f) => makeService(f).importRuleBundleToBlueprint(BP, "rb-x", [], 0, []),
    ],
  ];

  for (const [name, write] of refusals) {
    it(`${name} is refused and leaves the deletion untouched`, async () => {
      await expect(write(fake)).rejects.toBeInstanceOf(BlueprintArchivedSaveError);

      expect(fake.upserts).toEqual([]);
      expect(rootProps(fake)?.isArchived).toBe(true);
      expect(rootProps(fake)?.name).toBe("Save round trip");
    });
  }

  it("rename works again after a restore", async () => {
    await makeService(fake).setArchived(BP, false);
    await makeService(fake).renameBlueprint(BP, "back again");
    expect(rootProps(fake)?.name).toBe("back again");
  });
});
