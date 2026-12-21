import type { BlueprintDefinition, BlueprintReference, User } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { beforeEach, describe, expect, it, vi } from "vitest";
import BlueprintService from "./blueprint.service";

const dms = vi.hoisted(() => ({
  delete: vi.fn(),
  save: vi.fn(),
  getAccessRights: vi.fn(),
}));

vi.mock("@/Blueprint/service/blueprint-dms.service", () => ({
  default: class MockBlueprintDMSService {
    delete = dms.delete;
    save = dms.save;
    getAccessRights = dms.getAccessRights;
  },
}));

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
    dms.save.mockResolvedValue(minimalReference());
    dms.delete.mockResolvedValue(undefined);
  });

  describe("getAccessRights", () => {
    it("delegates to dmsService.getAccessRights", () => {
      const svc = new BlueprintService(createMockCogniteClient(), baseUser());
      const ref = minimalReference({ visibility: "PUBLIC" });
      dms.getAccessRights.mockReturnValueOnce("READ");
      expect(svc.getAccessRights(ref)).toBe("READ");
      expect(dms.getAccessRights).toHaveBeenCalledWith(ref);
    });
  });

  describe("viewer guards", () => {
    it("rejects delete and save for viewer", async () => {
      const svc = new BlueprintService(createMockCogniteClient(), baseUser({ role: "viewer" }));
      await expect(svc.delete("bp")).rejects.toThrow("do not have permission to delete");
      await expect(
        svc.save({ externalId: "e1", name: "n" } as BlueprintDefinition)
      ).rejects.toThrow("do not have permission to save");
      expect(dms.delete).not.toHaveBeenCalled();
      expect(dms.save).not.toHaveBeenCalled();
    });

    it("delegates save for editor and rejects when user identity cannot be resolved", async () => {
      const editorSvc = new BlueprintService(
        createMockCogniteClient(),
        baseUser({ role: "editor" })
      );
      await editorSvc.save({ externalId: "e1", name: "n" } as BlueprintDefinition);
      expect(dms.save).toHaveBeenCalled();

      const anonSvc = new BlueprintService(createMockCogniteClient(), { role: "editor" });
      await expect(
        anonSvc.save({ externalId: "e1", name: "n" } as BlueprintDefinition)
      ).rejects.toThrow("save: Cannot save blueprint without a resolvable user identity");
    });
  });
});
