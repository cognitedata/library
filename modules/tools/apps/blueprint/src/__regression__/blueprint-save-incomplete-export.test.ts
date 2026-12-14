/**
 * REGRESSION: the service's "export looks incomplete" guard threw inside a try whose catch
 * logged and went on, so it never stopped a save; only the 10-deletes-per-save cap protected
 * DMS. An export that lost most shapes without a user delete behind it now refuses the save
 * before anything is written, while real (even very large) deletes still go through.
 *
 * LOCK: the "refused" cases below fail on the old code (the save resolved and deleted shapes).
 *
 * REGRESSION (1.2.0): blueprints saved by 1.0.x hold leaked relation-badge rows
 * (`rbadge_*`, one per box). Load strips them, so the export is about half of what DMS lists and
 * the first housekeeping save (sheet copies) was refused on open. Leaked overlay rows are not
 * shapes: the guard leaves them out of both counts, and the save deletes them as a repair.
 */

import { buildCanvasShapeDmsExternalId } from "@/Blueprint/service/blueprint-dms-external-ids";
import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import { BlueprintSaveSkippedError } from "@/Blueprint/service/cdf-error-utils";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CanvasShapeInstance, DirectRelation } from "@/utils/cdf/blueprint-types";
import { BLUEPRINT_SPACE } from "@/utils/cdf/blueprint-views";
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

const BP = "bp-guard";

function rect(id: string) {
  return { className: "Rect", attrs: { id, x: 10, y: 20, width: 100, height: 50 }, children: [] };
}

function rects(count: number, prefix = "s") {
  return Array.from({ length: count }, (_, i) => rect(`${prefix}${i}`));
}

type GuardInternals = {
  listCanvasShapeRefsByBlueprintRelation(id: string): Promise<DirectRelation[]>;
  rememberLoadedShapeRows(blueprintId: string, shapes: CanvasShapeInstance[]): void;
};

/** A service whose "DMS" holds exactly the shapes it was last asked to save. */
async function setup(initialShapes: ReturnType<typeof rect>[]) {
  const client: CogniteClient = createMockCogniteClient({ project: "test-project" });
  vi.spyOn(client.instances, "query").mockRejectedValue(new Error("query unavailable"));
  const stored = new Set<string>();
  const upsert = vi.spyOn(client.instances, "upsert").mockResolvedValue({ items: [] } as never);
  const deleted: string[] = [];
  vi.spyOn(client.instances, "delete").mockImplementation(async (items) => {
    for (const item of items) {
      deleted.push(item.externalId);
      stored.delete(item.externalId);
    }
    return {} as never;
  });
  vi.spyOn(client.instances, "list").mockResolvedValue({ items: [] } as never);
  const service = new BlueprintDMSService(client, {
    email: "test@example.com",
    uid: "test-user-uid",
    cdfUserExternalId: "test-cdf-user",
    role: "editor",
  });
  for (const shape of initialShapes) {
    stored.add(await buildCanvasShapeDmsExternalId(BP, shape.attrs.id));
  }
  const listRefs = vi
    .spyOn(service as unknown as GuardInternals, "listCanvasShapeRefsByBlueprintRelation")
    .mockImplementation(async () =>
      [...stored].map((externalId) => ({ space: BLUEPRINT_SPACE, externalId }))
    );
  vi.spyOn(
    service as unknown as { blueprintNodeExists(id: string): Promise<boolean> },
    "blueprintNodeExists"
  ).mockResolvedValue(true);
  const blueprint = (shapes: ReturnType<typeof rect>[]) =>
    makeBlueprintDefinition({
      externalId: BP,
      ornateShapes: shapes,
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
    });
  // The first save primes the in-session baseline the way a load does.
  await service.save(blueprint(initialShapes), { newBlueprint: true, forceFullSave: true });
  for (const shape of initialShapes) {
    stored.add(await buildCanvasShapeDmsExternalId(BP, shape.attrs.id));
  }
  upsert.mockClear();
  listRefs.mockClear();
  deleted.length = 0;
  return { service, blueprint, deleted, upsert, listRefs, stored };
}

/** DMS also holds one leaked relation-badge row per shape, as a 1.0.x save left them; load saw them. */
async function withLeakedBadges(
  ctx: Awaited<ReturnType<typeof setup>>,
  shapes: ReturnType<typeof rect>[]
) {
  const rows: CanvasShapeInstance[] = [];
  for (const shape of shapes) {
    rows.push({
      externalId: await buildCanvasShapeDmsExternalId(BP, shape.attrs.id),
      space: BLUEPRINT_SPACE,
      shapeType: "RECT",
      shapeConfig: { id: shape.attrs.id, ...shape },
    } as unknown as CanvasShapeInstance);
  }
  const leaked: string[] = [];
  for (const shape of shapes) {
    const id = `rbadge_${shape.attrs.id}`;
    const externalId = await buildCanvasShapeDmsExternalId(BP, id);
    ctx.stored.add(externalId);
    leaked.push(externalId);
    rows.push({
      externalId,
      space: BLUEPRINT_SPACE,
      shapeType: "RECT",
      attrsName: "relation-badge-group",
      shapeConfig: {
        id,
        className: "Group",
        attrs: { id, name: "relation-badge-group" },
        children: [],
      },
    } as unknown as CanvasShapeInstance);
  }
  // What load records from the rows it read, badges included.
  (ctx.service as unknown as GuardInternals).rememberLoadedShapeRows(BP, rows);
  return leaked;
}

describe("BlueprintDMSService.save: export completeness guard", () => {
  describe("legitimate removals are never blocked", () => {
    it("a user delete of most shapes (marked as a user edit) saves and removes them", async () => {
      const all = rects(120);
      const { service, blueprint, deleted } = await setup(all);
      service.markUserEdit(BP);
      await expect(service.save(blueprint(all.slice(0, 10)))).resolves.toBeDefined();
      expect(deleted).toHaveLength(110);
    });

    it("a delete passed as a user-edit save option saves and removes the shapes", async () => {
      const all = rects(80);
      const { service, blueprint, deleted } = await setup(all);
      await expect(
        service.save(blueprint(all.slice(0, 20)), { userEdit: true })
      ).resolves.toBeDefined();
      expect(deleted).toHaveLength(60);
    });

    it("deleting every shape of a sheet with many boxes saves", async () => {
      const sheet = {
        className: "Group",
        attrs: { id: "sheet-a", type: "GROUP", wrapsFileId: "file-a" },
        children: rects(70, "box"),
      };
      const other = rects(5, "other");
      const { service, blueprint } = await setup([sheet as never, ...other]);
      service.markUserEdit(BP);
      await expect(service.save(blueprint(other))).resolves.toBeDefined();
    });

    it("annotation-update removals (an undo step, so a user edit) save", async () => {
      const all = rects(60);
      const { service, blueprint, deleted } = await setup(all);
      service.markUserEdit(BP);
      await service.save(blueprint(all.slice(0, 10)), { forceFullSave: true });
      expect(deleted).toHaveLength(50);
    });

    it("small removals below the shape-count floor save without a user edit", async () => {
      const all = rects(30);
      const { service, blueprint } = await setup(all);
      await expect(service.save(blueprint(all.slice(0, 5)))).resolves.toBeDefined();
    });

    it("shapes the page keeps out of the export still count as present", async () => {
      const all = rects(100);
      const { service, blueprint, deleted } = await setup(all);
      service.setShapesToKeepOnSave(
        BP,
        all.slice(10).map((s) => s.attrs.id)
      );
      await expect(service.save(blueprint(all.slice(0, 10)))).resolves.toBeDefined();
      expect(deleted).toHaveLength(0);
    });

    it("an unchanged export saves", async () => {
      const all = rects(100);
      const { service, blueprint } = await setup(all);
      await expect(service.save(blueprint(all))).resolves.toBeDefined();
    });
  });

  describe("an incomplete export with no user delete behind it", () => {
    it("is refused before anything is written or deleted", async () => {
      const all = rects(100);
      const { service, blueprint, deleted, upsert } = await setup(all);
      await expect(service.save(blueprint(all.slice(0, 20)))).rejects.toBeInstanceOf(
        BlueprintSaveSkippedError
      );
      expect(deleted).toHaveLength(0);
      expect(upsert).not.toHaveBeenCalled();
    });

    it("the refusal names the counts", async () => {
      const all = rects(100);
      const { service, blueprint } = await setup(all);
      await expect(service.save(blueprint(all.slice(0, 20)))).rejects.toThrow(
        "canvas export looks incomplete (20 flat shapes vs 100 in DMS)"
      );
    });

    it("is refused even after a user edit that an earlier save already covered", async () => {
      const all = rects(100);
      const { service, blueprint } = await setup(all);
      service.markUserEdit(BP);
      await service.save(blueprint(all));
      await expect(service.save(blueprint(all.slice(0, 20)))).rejects.toBeInstanceOf(
        BlueprintSaveSkippedError
      );
    });

    it("lets the removal through once the user's next edit is marked", async () => {
      const all = rects(100);
      const { service, blueprint, deleted } = await setup(all);
      await expect(service.save(blueprint(all.slice(0, 20)))).rejects.toBeInstanceOf(
        BlueprintSaveSkippedError
      );
      service.markUserEdit(BP);
      await expect(service.save(blueprint(all.slice(0, 20)))).resolves.toBeDefined();
      expect(deleted).toHaveLength(80);
    });

    it("a save after the refusal goes through once the export is complete again", async () => {
      const all = rects(100);
      const { service, blueprint } = await setup(all);
      await expect(service.save(blueprint(all.slice(0, 20)))).rejects.toBeInstanceOf(
        BlueprintSaveSkippedError
      );
      await expect(service.save(blueprint(all))).resolves.toBeDefined();
    });

    it("proceeds when the shape listing itself fails (cannot verify, not a refusal)", async () => {
      const all = rects(100);
      const { service, blueprint, listRefs } = await setup(all);
      listRefs.mockRejectedValue(new Error("network"));
      // Without a listing, the delta delete cannot run either; the save must not be refused for
      // a transient read failure of the guard itself.
      const result = await service.save(blueprint(all)).catch((e: unknown) => e);
      expect(result).not.toBeInstanceOf(BlueprintSaveSkippedError);
    });
  });

  describe("leaked relation-badge rows from older saves", () => {
    it("do not count as shapes: the housekeeping save goes through and deletes them", async () => {
      const all = rects(100);
      const ctx = await setup(all);
      const leaked = await withLeakedBadges(ctx, all);
      // The housekeeping save after sheet copies: one sheet attribute changes, no user edit.
      const housekeeping = [{ ...all[0], attrs: { ...all[0].attrs, x: 11 } }, ...all.slice(1)];
      await expect(ctx.service.save(ctx.blueprint(housekeeping))).resolves.toBeDefined();
      expect(new Set(ctx.deleted)).toEqual(new Set(leaked));
    });

    it("an export that really lost shapes is still refused", async () => {
      const all = rects(100);
      const ctx = await setup(all);
      await withLeakedBadges(ctx, all);
      await expect(ctx.service.save(ctx.blueprint(all.slice(0, 20)))).rejects.toThrow(
        "canvas export looks incomplete (20 flat shapes vs 100 in DMS)"
      );
      expect(ctx.deleted).toHaveLength(0);
    });
  });
});
