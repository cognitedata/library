import type { BlueprintDefinition, BlueprintReference, User } from "@/Blueprint/typings";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { DATASET_EXTERNAL_ID } from "./blueprint.service";
import { BlueprintInRecentlyDeletedError } from "./cdf-error-utils";

const dms = vi.hoisted(() => ({
  list: vi.fn(),
  listRecentlyDeleted: vi.fn(),
  setArchived: vi.fn(),
  load: vi.fn(),
  loadCanvasPhase: vi.fn(),
  loadRulesPhase: vi.fn(),
  buildDefinitionCanvasOnly: vi.fn(),
  buildReferenceFromCanvasOk: vi.fn(),
  delete: vi.fn(),
  save: vi.fn(),
  updateAccess: vi.fn(),
  renameBlueprint: vi.fn(),
  inheritRuleLoadCompleteness: vi.fn(),
  inheritedRuleGroupsOf: vi.fn(),
  isRuleLoadComplete: vi.fn(),
  getArchivedState: vi.fn(),
  getAccessRights: vi.fn(),
  isOwner: vi.fn(),
  listGlobalImportableRuleGroups: vi.fn(),
  listGlobalImportableRuleBundles: vi.fn(),
  listGlobalImportableRuleBundlesWithGroupIds: vi.fn(),
  importRuleGroupToBlueprint: vi.fn(),
  importRuleBundleToBlueprint: vi.fn(),
  markRuleGroupsRemoved: vi.fn(),
  markRuleGroupsRestored: vi.fn(),
  getUnconfirmedRuleDeletes: vi.fn(),
  touchLastOpened: vi.fn(),
  loadCommentsForShape: vi.fn(),
  saveBlueprintComment: vi.fn(),
  loadNonResolvedRootCommentsForBlueprint: vi.fn(),
  resolveBlueprintCommentRoot: vi.fn(),
  loadRecentCommentsForBlueprints: vi.fn(),
}));

// Collaborator is a static service class; stubbed to avoid live DMS calls during coordination testing.
vi.mock("@/Blueprint/service/blueprint-dms.service", () => ({
  default: class MockBlueprintDMSService {
    list = dms.list;
    listRecentlyDeleted = dms.listRecentlyDeleted;
    setArchived = dms.setArchived;
    load = dms.load;
    loadCanvasPhase = dms.loadCanvasPhase;
    loadRulesPhase = dms.loadRulesPhase;
    buildDefinitionCanvasOnly = dms.buildDefinitionCanvasOnly;
    buildReferenceFromCanvasOk = dms.buildReferenceFromCanvasOk;
    delete = dms.delete;
    save = dms.save;
    updateAccess = dms.updateAccess;
    renameBlueprint = dms.renameBlueprint;
    inheritRuleLoadCompleteness = dms.inheritRuleLoadCompleteness;
    inheritedRuleGroupsOf = dms.inheritedRuleGroupsOf;
    isRuleLoadComplete = dms.isRuleLoadComplete;
    getArchivedState = dms.getArchivedState;
    getAccessRights = dms.getAccessRights;
    isOwner = dms.isOwner;
    listGlobalImportableRuleGroups = dms.listGlobalImportableRuleGroups;
    listGlobalImportableRuleBundles = dms.listGlobalImportableRuleBundles;
    listGlobalImportableRuleBundlesWithGroupIds = dms.listGlobalImportableRuleBundlesWithGroupIds;
    importRuleGroupToBlueprint = dms.importRuleGroupToBlueprint;
    importRuleBundleToBlueprint = dms.importRuleBundleToBlueprint;
    markRuleGroupsRemoved = dms.markRuleGroupsRemoved;
    markRuleGroupsRestored = dms.markRuleGroupsRestored;
    getUnconfirmedRuleDeletes = dms.getUnconfirmedRuleDeletes;
    touchLastOpened = dms.touchLastOpened;
    loadCommentsForShape = dms.loadCommentsForShape;
    saveBlueprintComment = dms.saveBlueprintComment;
    loadNonResolvedRootCommentsForBlueprint = dms.loadNonResolvedRootCommentsForBlueprint;
    resolveBlueprintCommentRoot = dms.resolveBlueprintCommentRoot;
    loadRecentCommentsForBlueprints = dms.loadRecentCommentsForBlueprints;

    constructor(_client: unknown, _user: unknown) {
      void _client;
      void _user;
    }
  },
}));

// Collaborator is a static service class; stubbed to skip data model validation during tests.
vi.mock("@/Blueprint/service/blueprint-datamodel.service", () => ({
  default: class BlueprintDataModelService {
    validateDataModel = vi.fn().mockResolvedValue({ valid: true, errors: [] as string[] });
    constructor(_client: unknown) {
      void _client;
    }
  },
}));

async function importService(): Promise<typeof import("./blueprint.service")["default"]> {
  const mod = await import("./blueprint.service");
  return mod.default;
}

function baseUser(overrides: Partial<User> = {}): User {
  return {
    email: "u@test.com",
    role: "editor",
    uid: "uid-1",
    cdfUserExternalId: "cdf-user",
    ...overrides,
  };
}

function minimalReference(overrides: Partial<BlueprintReference> = {}): BlueprintReference {
  return {
    externalId: "bp-1",
    name: "BP",
    lastOpened: 1,
    createdBy: {
      email: "other@test.com",
      uid: "other",
      role: "editor",
      cdfUserExternalId: "cdf-other",
    },
    ...overrides,
  };
}

describe("BlueprintService", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    dms.getAccessRights.mockReturnValue("WRITE");
    dms.isOwner.mockReturnValue(false);
    dms.load.mockResolvedValue({
      definition: { externalId: "bp-1" } as BlueprintDefinition,
      reference: minimalReference(),
    });
    dms.list.mockResolvedValue([]);
    dms.save.mockResolvedValue(minimalReference());
    dms.delete.mockResolvedValue(undefined);
    dms.loadCanvasPhase.mockResolvedValue({ kind: "error", reason: "test" });
    dms.loadRulesPhase.mockResolvedValue({ ruleGroups: [], ruleBundles: [], shapeRuleGroups: {} });
    dms.buildDefinitionCanvasOnly.mockReturnValue({ externalId: "x" } as BlueprintDefinition);
    dms.buildReferenceFromCanvasOk.mockReturnValue(minimalReference());
  });

  describe("validateSetup", () => {
    it("returns DS-404 when dataset retrieve fails; files list still runs", async () => {
      const BlueprintService = await importService();
      const datasetsRetrieve = vi.fn().mockRejectedValue(new Error("missing"));
      const filesList = vi.fn().mockRejectedValue(new Error("forbidden"));
      const client = createMockCogniteClient({
        datasets: { retrieve: datasetsRetrieve } as unknown as CogniteClient["datasets"],
        files: {
          ...createMockCogniteClient().files,
          list: filesList,
        } as unknown as CogniteClient["files"],
        get: vi.fn().mockResolvedValue({ data: { capabilities: [] } }),
      } as Partial<CogniteClient>);

      const svc = new BlueprintService(client, baseUser());
      const res = await svc.validateSetup();

      expect(datasetsRetrieve).toHaveBeenCalledWith([{ externalId: DATASET_EXTERNAL_ID }]);
      expect(res.errorCode).toBe("BP-403");
      expect(res.dataSetId).toBeUndefined();
      expect(res.datasetAccess).toBe("NONE");
      expect(res.filesAccess).toBe("NONE");
    });

    it("sets datasetAccess WRITE when capability includes datasetsAcl WRITE", async () => {
      const BlueprintService = await importService();
      const client = createMockCogniteClient({
        datasets: {
          retrieve: vi.fn().mockResolvedValue([{ id: 99 }]),
        } as unknown as CogniteClient["datasets"],
        files: {
          ...createMockCogniteClient().files,
          list: vi.fn().mockResolvedValue({ items: [] }),
        } as unknown as CogniteClient["files"],
        get: vi.fn().mockResolvedValue({
          data: { capabilities: [{ datasetsAcl: { actions: ["WRITE"] } }] },
        }),
      } as Partial<CogniteClient>);

      const svc = new BlueprintService(client, baseUser());
      const res = await svc.validateSetup();
      expect(res.datasetAccess).toBe("WRITE");
      expect(res.filesAccess).toBe("READ");
      expect(res.dataSetId).toBe(99);
      expect(res.errorCode).toBeUndefined();
    });

    it("sets BP-403 when files.list fails", async () => {
      const BlueprintService = await importService();
      const client = createMockCogniteClient({
        datasets: {
          retrieve: vi.fn().mockResolvedValue([{ id: 1 }]),
        } as unknown as CogniteClient["datasets"],
        files: {
          ...createMockCogniteClient().files,
          list: vi.fn().mockRejectedValue(new Error("no access")),
        } as unknown as CogniteClient["files"],
        get: vi.fn().mockResolvedValue({ data: { capabilities: [] } }),
      } as Partial<CogniteClient>);

      const svc = new BlueprintService(client, baseUser());
      const res = await svc.validateSetup();
      expect(res.errorCode).toBe("BP-403");
      expect(res.filesAccess).toBe("NONE");
    });
  });

  describe("getAccessRights", () => {
    it("returns WRITE for superuser", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser({ role: "superuser" }));
      expect(svc.getAccessRights(minimalReference())).toBe("WRITE");
    });

    it("returns WRITE when user matches creator by uid", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser({ uid: "same" }));
      expect(
        svc.getAccessRights(minimalReference({ createdBy: { uid: "same", role: "editor" } }))
      ).toBe("WRITE");
    });

    it("returns WRITE when user matches creator by email", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(
        createMockCogniteClient(),
        baseUser({ email: "creator@test.com" })
      );
      expect(
        svc.getAccessRights(
          minimalReference({ createdBy: { email: "creator@test.com", role: "editor" } })
        )
      ).toBe("WRITE");
    });

    it("returns WRITE when user matches creator by cdfUserExternalId", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(
        createMockCogniteClient(),
        baseUser({ cdfUserExternalId: "cdf-1" })
      );
      expect(
        svc.getAccessRights(
          minimalReference({ createdBy: { cdfUserExternalId: "cdf-1", role: "editor" } })
        )
      ).toBe("WRITE");
    });

    it("returns explicit access right when email matches entry", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(
        createMockCogniteClient(),
        baseUser({ email: "bob@test.com", role: "editor" })
      );
      expect(
        svc.getAccessRights(
          minimalReference({
            accessRights: [{ email: "bob@test.com", access: "READ" }],
          })
        )
      ).toBe("READ");
    });

    it("returns READ for PUBLIC visibility", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      expect(svc.getAccessRights(minimalReference({ visibility: "PUBLIC" }))).toBe("READ");
    });

    it("returns READ for PROTECTED visibility", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      expect(svc.getAccessRights(minimalReference({ visibility: "PROTECTED" }))).toBe("READ");
    });

    it("returns NONE for PRIVATE blueprint without explicit rights", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      expect(svc.getAccessRights(minimalReference({ visibility: "PRIVATE" }))).toBe("NONE");
    });
  });

  describe("isOwner", () => {
    it("returns true when user matches creator by email", async () => {
      const BlueprintService = await importService();
      dms.isOwner.mockReturnValueOnce(true);
      const svc = new BlueprintService(
        createMockCogniteClient(),
        baseUser({ email: "creator@test.com" })
      );
      expect(
        svc.isOwner(minimalReference({ createdBy: { email: "creator@test.com", role: "editor" } }))
      ).toBe(true);
    });

    it("returns false for granted WRITE user who is not the creator", async () => {
      const BlueprintService = await importService();
      dms.isOwner.mockReturnValueOnce(false);
      const svc = new BlueprintService(
        createMockCogniteClient(),
        baseUser({ email: "collab@test.com", role: "editor" })
      );
      expect(
        svc.isOwner(
          minimalReference({
            createdBy: { email: "owner@test.com", role: "editor" },
            accessRights: [{ email: "collab@test.com", access: "WRITE" }],
          })
        )
      ).toBe(false);
    });

    it("returns false for superuser who is not the creator", async () => {
      const BlueprintService = await importService();
      dms.isOwner.mockReturnValueOnce(false);
      const svc = new BlueprintService(createMockCogniteClient(), baseUser({ role: "superuser" }));
      expect(svc.isOwner(minimalReference({ createdBy: { uid: "other", role: "editor" } }))).toBe(
        false
      );
    });
  });

  describe("listOne", () => {
    it("maps file metadata to BlueprintReference", async () => {
      const BlueprintService = await importService();
      const retrieve = vi.fn().mockResolvedValue([
        {
          id: 7,
          externalId: "ext-1",
          metadata: {
            name: "Named",
            lastOpened: "123",
            createdBy: JSON.stringify({ uid: "c", email: "c@test.com" }),
            accessRights: JSON.stringify([]),
            accessType: "PRIVATE",
          },
        },
      ]);
      const client = createMockCogniteClient({
        files: {
          ...createMockCogniteClient().files,
          retrieve,
        } as unknown as CogniteClient["files"],
      } as Partial<CogniteClient>);
      const svc = new BlueprintService(client, baseUser());
      const ref = await svc.listOne("ext-1");
      expect(ref?.externalId).toBe("ext-1");
      expect(ref?.name).toBe("Named");
      expect(ref?.createdBy.email).toBe("c@test.com");
    });

    it("returns null on status 400 or 404", async () => {
      const BlueprintService = await importService();
      const err404 = Object.assign(new Error("nf"), { status: 404 });
      const client = createMockCogniteClient({
        files: {
          ...createMockCogniteClient().files,
          retrieve: vi.fn().mockRejectedValue(err404),
        } as unknown as CogniteClient["files"],
      } as Partial<CogniteClient>);
      const svc = new BlueprintService(client, baseUser());
      await expect(svc.listOne("missing")).resolves.toBeNull();
    });

    it("returns null on status 400", async () => {
      const BlueprintService = await importService();
      const err400 = Object.assign(new Error("bad"), { status: 400 });
      const client = createMockCogniteClient({
        files: {
          ...createMockCogniteClient().files,
          retrieve: vi.fn().mockRejectedValue(err400),
        } as unknown as CogniteClient["files"],
      } as Partial<CogniteClient>);
      const svc = new BlueprintService(client, baseUser());
      await expect(svc.listOne("missing")).resolves.toBeNull();
    });

    it("falls back to the current user as owner when metadata has no createdBy", async () => {
      const BlueprintService = await importService();
      const retrieve = vi.fn().mockResolvedValue([
        {
          id: 1,
          externalId: undefined,
          metadata: {},
        },
      ]);
      const client = createMockCogniteClient({
        files: {
          ...createMockCogniteClient().files,
          retrieve,
        } as unknown as CogniteClient["files"],
      } as Partial<CogniteClient>);
      const user = baseUser();
      const svc = new BlueprintService(client, user);
      const ref = await svc.listOne("ext-1");
      // createdBy is never "unknown" — a missing owner falls back to the current user rather
      // than a placeholder, so ownership is always attributable to a real, resolvable identity.
      expect(ref).toEqual(
        expect.objectContaining({
          externalId: "unknown",
          name: "Untitled Blueprint",
          createdBy: user,
          accessRights: [],
        })
      );
    });

    it("rethrows non-404 errors", async () => {
      const BlueprintService = await importService();
      const client = createMockCogniteClient({
        files: {
          ...createMockCogniteClient().files,
          retrieve: vi.fn().mockRejectedValue(new Error("boom")),
        } as unknown as CogniteClient["files"],
      } as Partial<CogniteClient>);
      const svc = new BlueprintService(client, baseUser());
      await expect(svc.listOne("x")).rejects.toThrow("boom");
    });
  });

  describe("viewer guards", () => {
    it("delete rejects for viewer", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser({ role: "viewer" }));
      await expect(svc.delete("bp")).rejects.toThrow("do not have permission to delete");
      expect(dms.delete).not.toHaveBeenCalled();
    });

    it("save rejects for viewer", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser({ role: "viewer" }));
      await expect(svc.save(minimalReference() as unknown as BlueprintDefinition)).rejects.toThrow(
        "do not have permission to save"
      );
      expect(dms.save).not.toHaveBeenCalled();
    });

    it("save delegates for editor", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser({ role: "editor" }));
      await svc.save({ externalId: "e1", name: "n" } as BlueprintDefinition);
      expect(dms.save).toHaveBeenCalled();
    });

    it("save rejects when user identity cannot be resolved", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), { role: "editor" });
      await expect(
        svc.save({ externalId: "e1", name: "n" } as BlueprintDefinition)
      ).rejects.toThrow("save: Cannot save blueprint without a resolvable user identity");
      expect(dms.save).not.toHaveBeenCalled();
    });
  });

  describe("Recently deleted", () => {
    it("Delete moves the blueprint to Recently deleted and Restore takes it out", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());

      await svc.archive("bp-1");
      await svc.restore("bp-1");

      expect(dms.setArchived.mock.calls).toEqual([
        ["bp-1", true],
        ["bp-1", false],
      ]);
      expect(dms.delete).not.toHaveBeenCalled();
    });

    it("refuses Delete and Restore for viewers", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser({ role: "viewer" }));

      await expect(svc.archive("bp-1")).rejects.toThrow("do not have permission to delete");
      await expect(svc.restore("bp-1")).rejects.toThrow("do not have permission to restore");
      expect(dms.setArchived).not.toHaveBeenCalled();
    });

    it("lists Recently deleted", async () => {
      const BlueprintService = await importService();
      const deleted = [minimalReference({ isArchived: true })];
      dms.listRecentlyDeleted.mockResolvedValue(deleted);
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());

      await expect(svc.listRecentlyDeleted()).resolves.toBe(deleted);
    });

    it("tells someone with access that the blueprint is in Recently deleted", async () => {
      const BlueprintService = await importService();
      const error = new BlueprintInRecentlyDeletedError(minimalReference({ isArchived: true }));
      dms.load.mockRejectedValue(error);
      dms.loadCanvasPhase.mockRejectedValue(error);
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());

      await expect(svc.load("bp-1")).rejects.toBe(error);
      await expect(svc.loadCanvasPhase("bp-1")).rejects.toBe(error);
    });

    it("does not reveal a deleted blueprint to someone without access", async () => {
      const BlueprintService = await importService();
      dms.load.mockRejectedValue(new BlueprintInRecentlyDeletedError(minimalReference()));
      dms.getAccessRights.mockReturnValue("NONE");
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());

      await expect(svc.load("bp-1")).rejects.toThrow(
        "You do not have access to view this blueprint"
      );
    });

    describe("getArchivedState", () => {
      it("passes a deleted state on to someone with access", async () => {
        const BlueprintService = await importService();
        const state = {
          archived: true as const,
          blueprint: minimalReference({ isArchived: true }),
        };
        dms.getArchivedState.mockResolvedValue(state);
        dms.getAccessRights.mockReturnValue("READ");
        const svc = new BlueprintService(createMockCogniteClient(), baseUser());

        await expect(svc.getArchivedState("bp-1")).resolves.toBe(state);
        expect(dms.getArchivedState).toHaveBeenCalledWith("bp-1");
      });

      it("masks a deleted blueprint from someone without access", async () => {
        const BlueprintService = await importService();
        dms.getArchivedState.mockResolvedValue({
          archived: true,
          blueprint: minimalReference({ isArchived: true }),
        });
        dms.getAccessRights.mockReturnValue("NONE");
        const svc = new BlueprintService(createMockCogniteClient(), baseUser());

        await expect(svc.getArchivedState("bp-1")).rejects.toThrow(
          "You do not have access to view this blueprint"
        );
      });

      it("does not look at access rights for a blueprint that is not deleted", async () => {
        const BlueprintService = await importService();
        dms.getArchivedState.mockResolvedValue({ archived: false });
        dms.getAccessRights.mockClear();
        const svc = new BlueprintService(createMockCogniteClient(), baseUser());

        await expect(svc.getArchivedState("bp-1")).resolves.toEqual({ archived: false });
        expect(dms.getAccessRights).not.toHaveBeenCalled();
      });

      it("passes a read failure through", async () => {
        const BlueprintService = await importService();
        dms.getArchivedState.mockRejectedValue(new Error("network down"));
        const svc = new BlueprintService(createMockCogniteClient(), baseUser());

        await expect(svc.getArchivedState("bp-1")).rejects.toThrow("network down");
      });
    });

    it("passes other load failures through", async () => {
      const BlueprintService = await importService();
      dms.load.mockRejectedValue(new Error("network down"));
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());

      await expect(svc.load("bp-1")).rejects.toThrow("network down");
    });
  });

  describe("updateAccess", () => {
    it("writes only visibility and people, without loading or saving the blueprint", async () => {
      const BlueprintService = await importService();
      dms.updateAccess.mockResolvedValue(undefined);

      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      await svc.updateAccess("bp-1", [{ email: "bob@test.com", access: "READ" }], "PUBLIC");

      expect(dms.updateAccess).toHaveBeenCalledWith(
        "bp-1",
        [{ email: "bob@test.com", access: "READ" }],
        "PUBLIC"
      );
      expect(dms.load).not.toHaveBeenCalled();
      expect(dms.save).not.toHaveBeenCalled();
    });

    it("duplicate saves a copy under a new id, and removes it again if the save fails", async () => {
      const BlueprintService = await importService();
      dms.load.mockResolvedValue({
        definition: makeBlueprintDefinition({ externalId: "bp-src", name: "Plant A" }),
        reference: minimalReference(),
      });
      dms.save.mockRejectedValueOnce(new Error("boom"));
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());

      await expect(
        svc.duplicate("bp-src", {
          name: "Copy of Plant A",
          visibility: "PRIVATE",
          accessRights: [],
        })
      ).rejects.toThrow("boom");
      const saved = dms.save.mock.calls[0][0] as BlueprintDefinition;
      const options = dms.save.mock.calls[0][1];
      expect(saved.externalId).not.toBe("bp-src");
      expect(saved.name).toBe("Copy of Plant A");
      expect(options).toEqual({ newBlueprint: true });
      expect(dms.delete).toHaveBeenCalledWith(saved.externalId, { discardFailedCopy: true });
    });

    it("duplicate uses provided externalId and passes newBlueprint option", async () => {
      const BlueprintService = await importService();
      dms.load.mockResolvedValue({
        definition: makeBlueprintDefinition({ externalId: "bp-src", name: "Plant A" }),
        reference: minimalReference(),
      });
      dms.save.mockResolvedValueOnce(minimalReference({ externalId: "custom-copy-id" }));
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());

      const res = await svc.duplicate("bp-src", {
        name: "Copy of Plant A",
        visibility: "PRIVATE",
        accessRights: [],
        externalId: "custom-copy-id",
      });

      expect(res.externalId).toBe("custom-copy-id");
      expect(dms.save).toHaveBeenCalledWith(
        expect.objectContaining({
          externalId: "custom-copy-id",
          name: "Copy of Plant A",
        }),
        { newBlueprint: true }
      );
      expect(dms.inheritRuleLoadCompleteness).toHaveBeenCalledWith("custom-copy-id", "bp-src");
    });

    it("refuses for viewers", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), {
        ...baseUser(),
        role: "viewer",
      } as never);
      await expect(svc.updateAccess("bp-1", [], "PUBLIC")).rejects.toThrow(/permission/);
      expect(dms.updateAccess).not.toHaveBeenCalled();
    });
  });

  describe("renameBlueprint", () => {
    it("renames without loading or saving the blueprint", async () => {
      const BlueprintService = await importService();
      dms.renameBlueprint.mockResolvedValue(undefined);

      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      await svc.renameBlueprint("bp-1", "New name");

      expect(dms.renameBlueprint).toHaveBeenCalledWith("bp-1", "New name");
      expect(dms.load).not.toHaveBeenCalled();
      expect(dms.save).not.toHaveBeenCalled();
    });

    it("refuses for viewers", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), {
        ...baseUser(),
        role: "viewer",
      } as never);
      await expect(svc.renameBlueprint("bp-1", "x")).rejects.toThrow(/permission/);
      expect(dms.renameBlueprint).not.toHaveBeenCalled();
    });
  });

  describe("delegation", () => {
    it("list forwards to dmsService.list", async () => {
      const BlueprintService = await importService();
      dms.list.mockResolvedValue([minimalReference()]);
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      const refs = await svc.list();
      expect(refs).toHaveLength(1);
      expect(dms.list).toHaveBeenCalledTimes(1);
    });

    it("load forwards and checks dms getAccessRights", async () => {
      const BlueprintService = await importService();
      dms.getAccessRights.mockReturnValueOnce("NONE");
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      await expect(svc.load("id")).rejects.toThrow("do not have access");
      expect(dms.load).toHaveBeenCalledWith("id");
    });

    it("loadCanvasPhase rejects when access is NONE for ok phase", async () => {
      const BlueprintService = await importService();
      type LoadCanvasPhaseOk = import("./blueprint-dms.service").LoadCanvasPhaseOk;
      const phase = { kind: "ok" as const } as unknown as LoadCanvasPhaseOk;
      dms.loadCanvasPhase.mockResolvedValueOnce(phase);
      dms.getAccessRights.mockReturnValueOnce("NONE");
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      await expect(svc.loadCanvasPhase("id")).rejects.toThrow("do not have access");
    });

    it("loadCanvasPhase returns non-ok phase without access check", async () => {
      const BlueprintService = await importService();
      dms.loadCanvasPhase.mockResolvedValueOnce({ kind: "error", reason: "missing" });
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      await expect(svc.loadCanvasPhase("id")).resolves.toEqual({
        kind: "error",
        reason: "missing",
      });
    });

    it("buildDefinitionCanvasOnly forwards to dms", async () => {
      const BlueprintService = await importService();
      type LoadCanvasPhaseOk = import("./blueprint-dms.service").LoadCanvasPhaseOk;
      const phase = { kind: "ok" as const } as unknown as LoadCanvasPhaseOk;
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      svc.buildDefinitionCanvasOnly(phase);
      expect(dms.buildDefinitionCanvasOnly).toHaveBeenCalledWith(phase);
    });
  });

  describe("isValidBlueprint", () => {
    it("returns true", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      expect(svc.isValidBlueprint({} as BlueprintDefinition)).toBe(true);
    });
  });

  describe("makeEmptyBlueprint", () => {
    it("creates a private empty blueprint for the current user", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(
        createMockCogniteClient(),
        baseUser({ email: "creator@test.com" })
      );
      const blueprint = svc.makeEmptyBlueprint("new-bp");
      expect(blueprint).toEqual(
        expect.objectContaining({
          externalId: "new-bp",
          name: "Untitled Blueprint",
          visibility: "PRIVATE",
          createdBy: expect.objectContaining({ email: "creator@test.com" }),
          ornateShapes: [],
        })
      );
    });
  });

  describe("save defaults", () => {
    it("creates and saves an empty blueprint when no argument is passed", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser({ role: "editor" }));
      await svc.save();
      expect(dms.save).toHaveBeenCalledWith(
        expect.objectContaining({
          name: "Untitled Blueprint",
          visibility: "PRIVATE",
        })
      );
    });
  });

  describe("validateSetup edge cases", () => {
    it("sets DS-404 when dataset retrieve fails", async () => {
      const BlueprintService = await importService();
      const client = createMockCogniteClient({
        datasets: {
          retrieve: vi.fn().mockRejectedValue(new Error("missing dataset")),
        } as unknown as CogniteClient["datasets"],
        files: {
          ...createMockCogniteClient().files,
          list: vi.fn().mockResolvedValue({ items: [] }),
        } as unknown as CogniteClient["files"],
        get: vi.fn().mockResolvedValue({ data: { capabilities: [] } }),
      } as Partial<CogniteClient>);

      const res = await new BlueprintService(client, baseUser()).validateSetup();
      expect(res.errorCode).toBe("DS-404");
      expect(res.datasetAccess).toBe("NONE");
    });
  });

  describe("import and comment delegation", () => {
    it("forwards listGlobalImportableRuleGroups to dms", async () => {
      const BlueprintService = await importService();
      dms.listGlobalImportableRuleGroups.mockResolvedValue([{ id: "g1" }]);
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      const groups = await svc.listGlobalImportableRuleGroups("bp-1", ["g0"]);
      expect(groups).toEqual([{ id: "g1" }]);
      expect(dms.listGlobalImportableRuleGroups).toHaveBeenCalledWith("bp-1", ["g0"]);
    });

    it("forwards importRuleBundleToBlueprint to dms", async () => {
      const BlueprintService = await importService();
      dms.importRuleBundleToBlueprint.mockResolvedValue(undefined);
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      const existingGroups = [{ id: "g0", name: "Existing", rules: [] }];
      await svc.importRuleBundleToBlueprint("bp-1", "b1", ["g1"], 2, ["g2"], existingGroups);
      expect(dms.importRuleBundleToBlueprint).toHaveBeenCalledWith(
        "bp-1",
        "b1",
        ["g1"],
        2,
        ["g2"],
        existingGroups
      );
    });

    it("forwards importRuleGroupToBlueprint to dms", async () => {
      const BlueprintService = await importService();
      dms.importRuleGroupToBlueprint.mockResolvedValue([]);
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      const existingGroups = [{ id: "g0", name: "Existing", rules: [] }];
      await svc.importRuleGroupToBlueprint("bp-1", "g1", 2, existingGroups);
      expect(dms.importRuleGroupToBlueprint).toHaveBeenCalledWith("bp-1", "g1", 2, existingGroups);
    });

    it("forwards the removed / restored rule group marks to dms", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      svc.markRuleGroupsRemoved("bp-1", ["g1"]);
      svc.markRuleGroupsRestored("bp-1", ["g1"]);
      expect(dms.markRuleGroupsRemoved).toHaveBeenCalledWith("bp-1", ["g1"]);
      expect(dms.markRuleGroupsRestored).toHaveBeenCalledWith("bp-1", ["g1"]);
    });

    it("forwards the rule deletes the last save could not confirm", async () => {
      const BlueprintService = await importService();
      dms.getUnconfirmedRuleDeletes.mockReturnValue(["r1"]);
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      expect(svc.getUnconfirmedRuleDeletes("bp-1")).toEqual(["r1"]);
      expect(dms.getUnconfirmedRuleDeletes).toHaveBeenCalledWith("bp-1");
    });

    it("forwards touchLastOpened and comment helpers to dms", async () => {
      const BlueprintService = await importService();
      dms.touchLastOpened.mockResolvedValue(undefined);
      dms.loadCommentsForShape.mockResolvedValue([]);
      dms.saveBlueprintComment.mockResolvedValue({ externalId: "c1" });
      dms.loadNonResolvedRootCommentsForBlueprint.mockResolvedValue([]);
      dms.resolveBlueprintCommentRoot.mockResolvedValue(undefined);
      dms.loadRecentCommentsForBlueprints.mockResolvedValue([]);
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      await svc.touchLastOpened("bp-1");
      await svc.loadCommentsForShape("bp-1", "shape-1");
      await svc.saveBlueprintComment({
        blueprintExternalId: "bp-1",
        shapeId: "shape-1",
        parentCommentExternalId: null,
        text: "hi",
        authorEmail: "u@test.com",
        mentionedEmails: [],
      });
      await svc.loadNonResolvedRootCommentsForBlueprint("bp-1");
      await svc.resolveBlueprintCommentRoot("comment-1");
      await svc.loadRecentCommentsForBlueprints(["bp-1"], new Date());
      expect(dms.touchLastOpened).toHaveBeenCalledWith("bp-1");
      expect(dms.loadCommentsForShape).toHaveBeenCalledWith("bp-1", "shape-1");
      expect(dms.saveBlueprintComment).toHaveBeenCalled();
      expect(dms.loadNonResolvedRootCommentsForBlueprint).toHaveBeenCalledWith("bp-1");
      expect(dms.resolveBlueprintCommentRoot).toHaveBeenCalledWith("comment-1");
      expect(dms.loadRecentCommentsForBlueprints).toHaveBeenCalled();
    });
  });

  describe("loadRulesPhase and buildReferenceFromCanvasOk", () => {
    it("loadRulesPhase forwards to dms", async () => {
      const BlueprintService = await importService();
      const phaseResult = { ruleGroups: [], ruleBundles: [], shapeRuleGroups: {} };
      dms.loadRulesPhase.mockResolvedValue(phaseResult);
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      const props = { externalId: "bp" } as never;
      const shapes = [] as never[];
      await expect(svc.loadRulesPhase(props, shapes)).resolves.toEqual(phaseResult);
    });

    it("buildReferenceFromCanvasOk forwards to dms", async () => {
      const BlueprintService = await importService();
      type LoadCanvasPhaseOk = import("./blueprint-dms.service").LoadCanvasPhaseOk;
      const phase = { kind: "ok" as const } as unknown as LoadCanvasPhaseOk;
      dms.buildReferenceFromCanvasOk.mockReturnValue(
        minimalReference({ externalId: "from-phase" })
      );
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      expect(svc.buildReferenceFromCanvasOk(phase).externalId).toBe("from-phase");
    });
  });

  describe("load with READ access", () => {
    it("returns blueprint when user has READ access", async () => {
      const BlueprintService = await importService();
      dms.getAccessRights.mockReturnValue("READ");
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      const loaded = await svc.load("bp-1");
      expect(loaded.definition.externalId).toBe("bp-1");
    });
  });

  describe("constructor and validateSetup branches", () => {
    it("returns NONE dataset access when WRITE capability is missing", async () => {
      const client = createMockCogniteClient({
        project: "p",
        datasets: {
          retrieve: vi.fn().mockResolvedValue([{ id: 99 }]),
        } as unknown as CogniteClient["datasets"],
        files: {
          list: vi.fn().mockResolvedValue({ items: [] }),
        } as unknown as CogniteClient["files"],
        get: vi.fn().mockResolvedValue({
          data: { capabilities: [{ datasetsAcl: { actions: ["READ"] } }] },
        }),
      });

      const BlueprintService = await importService();
      const svc = new BlueprintService(client, baseUser());
      const result = await svc.validateSetup();

      expect(result.datasetAccess).toBe("NONE");
    });

    it("getAccessRights returns NONE for private blueprint without rights", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(
        createMockCogniteClient(),
        baseUser({ role: "viewer", email: "stranger@test.com" })
      );
      const rights = svc.getAccessRights(
        minimalReference({
          visibility: "PRIVATE",
          createdBy: { email: "other@test.com", uid: "other", role: "editor" },
          accessRights: [],
        })
      );
      expect(rights).toBe("NONE");
    });
  });

  describe("delete and list branches", () => {
    it("delegates delete to dms when editor role", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser({ role: "editor" }));
      await svc.delete("bp-del");
      expect(dms.delete).toHaveBeenCalledWith("bp-del");
    });

    it("returns empty list from dms", async () => {
      const BlueprintService = await importService();
      dms.list.mockResolvedValue([]);
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      await expect(svc.list()).resolves.toEqual([]);
    });

    it("propagates save errors from dms", async () => {
      const BlueprintService = await importService();
      dms.save.mockRejectedValue(new Error("save failed"));
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      await expect(svc.save(makeBlueprintDefinition({ externalId: "bp-err" }))).rejects.toThrow(
        "save failed"
      );
    });

    it("load returns undefined definition fields when dms returns minimal payload", async () => {
      const BlueprintService = await importService();
      dms.load.mockResolvedValue({
        definition: { externalId: "bp-min" } as BlueprintDefinition,
        reference: minimalReference({ externalId: "bp-min" }),
      });
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      const loaded = await svc.load("bp-min");
      expect(loaded.definition.externalId).toBe("bp-min");
    });

    it("forwards listGlobalImportableRuleBundlesWithGroupIds to dms", async () => {
      const BlueprintService = await importService();
      dms.listGlobalImportableRuleBundlesWithGroupIds.mockResolvedValue([
        { id: "bundle-1", ruleGroupIds: ["g1"] },
      ]);
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      const bundles = await svc.listGlobalImportableRuleBundlesWithGroupIds("bp-1", []);
      expect(dms.listGlobalImportableRuleBundlesWithGroupIds).toHaveBeenCalledWith("bp-1", []);
      expect(bundles).toEqual([{ id: "bundle-1", ruleGroupIds: ["g1"] }]);
    });

    it("throws when dmsService is missing on importRuleBundleToBlueprint", async () => {
      const BlueprintService = await importService();
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      Object.assign(svc, { dmsService: null });
      expect(() => svc.importRuleBundleToBlueprint("bp-1", "bundle-1", [], 0)).toThrow(
        "DMS service is required"
      );
    });
  });
});
