import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { makeBlueprintReference } from "@/test-utils/factories";
import { describe, expect, it } from "vitest";
import {
  BLUEPRINT_ACTIONS,
  type BlueprintActionAvailability,
  type BlueprintActionDefinition,
  DELETE_PERMANENTLY_NOT_ALLOWED,
  getBlueprintActionAvailability,
  getBlueprintActionDisabledReasons,
  getVisibleBlueprintActions,
  separatorBeforeMenuItem,
} from "./blueprint-actions";

const noDeletedActions = { restore: false, deletePermanently: false };

function service(access: "WRITE" | "READ" | "NONE", isOwner = false) {
  return {
    getAccessRights: () => access,
    isOwner: () => isOwner,
  } as unknown as Pick<IBlueprintService, "isOwner" | "getAccessRights">;
}

const blueprint = makeBlueprintReference({ externalId: "bp-1", name: "Plant" });

describe("getBlueprintActionAvailability", () => {
  it("lets the owner do everything on Home except Download", () => {
    expect(
      getBlueprintActionAvailability(blueprint, service("WRITE", true), {
        canEdit: true,
        canAdminister: false,
        place: "home",
      })
    ).toEqual({
      download: false,
      share: true,
      rename: true,
      duplicate: true,
      delete: true,
      ...noDeletedActions,
    });
  });

  it("offers Download only inside a blueprint", () => {
    const options = { canEdit: true, canAdminister: false };
    const home = getBlueprintActionAvailability(blueprint, service("WRITE"), {
      ...options,
      place: "home",
    });
    const inBlueprint = getBlueprintActionAvailability(blueprint, service("WRITE"), {
      ...options,
      place: "blueprint",
    });
    expect(home.download).toBe(false);
    expect(inBlueprint.download).toBe(true);
  });

  it("lets an editor with WRITE access share, rename and delete", () => {
    const a = getBlueprintActionAvailability(blueprint, service("WRITE"), {
      canEdit: true,
      canAdminister: false,
      place: "home",
    });
    expect(a).toMatchObject({ share: true, rename: true, duplicate: true, delete: true });
  });

  it("lets someone with READ access only duplicate", () => {
    const a = getBlueprintActionAvailability(blueprint, service("READ"), {
      canEdit: true,
      canAdminister: false,
      place: "home",
    });
    expect(a).toEqual({
      download: false,
      share: false,
      rename: false,
      duplicate: true,
      delete: false,
      ...noDeletedActions,
    });
  });

  it("offers a viewer nothing on Home", () => {
    const a = getBlueprintActionAvailability(blueprint, service("READ"), {
      canEdit: false,
      canAdminister: false,
      place: "home",
    });
    expect(Object.values(a).some(Boolean)).toBe(false);
  });

  it("offers an app role without edit nothing, even with WRITE access", () => {
    const a = getBlueprintActionAvailability(blueprint, service("WRITE", true), {
      canEdit: false,
      canAdminister: false,
      place: "home",
    });
    expect(Object.values(a).some(Boolean)).toBe(false);
  });

  it("does not offer duplicating a blueprint the user can't open", () => {
    const a = getBlueprintActionAvailability(blueprint, service("NONE"), {
      canEdit: true,
      canAdminister: false,
      place: "home",
    });
    expect(a.duplicate).toBe(false);
  });

  describe("a blueprint in Recently deleted", () => {
    const deleted = makeBlueprintReference({ externalId: "bp-del", isArchived: true });

    it("offers only Restore and Delete permanently, never the normal actions", () => {
      const a = getBlueprintActionAvailability(deleted, service("WRITE", true), {
        canEdit: true,
        canAdminister: false,
        place: "home",
      });
      expect(a).toEqual({
        download: false,
        share: false,
        rename: false,
        duplicate: false,
        delete: false,
        restore: true,
        deletePermanently: true,
      });
    });

    it("lets Restore follow Delete: hidden without WRITE access", () => {
      const a = getBlueprintActionAvailability(deleted, service("READ"), {
        canEdit: true,
        canAdminister: false,
        place: "home",
      });
      expect(a.restore).toBe(false);
      expect(a.deletePermanently).toBe(true);
    });

    it("offers a viewer nothing", () => {
      const a = getBlueprintActionAvailability(deleted, service("WRITE", true), {
        canEdit: false,
        canAdminister: false,
        place: "home",
      });
      expect(Object.values(a).some(Boolean)).toBe(false);
    });
  });
});

describe("getBlueprintActionDisabledReasons", () => {
  const deleted = makeBlueprintReference({ externalId: "bp-del", isArchived: true });

  it("lets the owner and superusers delete permanently", () => {
    expect(
      getBlueprintActionDisabledReasons(deleted, service("WRITE", true), { canAdminister: false })
    ).toEqual({});
    expect(
      getBlueprintActionDisabledReasons(deleted, service("WRITE", false), { canAdminister: true })
    ).toEqual({});
  });

  it("explains why anyone else can't delete permanently", () => {
    expect(
      getBlueprintActionDisabledReasons(deleted, service("WRITE", false), { canAdminister: false })
    ).toEqual({ deletePermanently: DELETE_PERMANENTLY_NOT_ALLOWED });
  });

  it("disables nothing on blueprints that are not deleted", () => {
    expect(
      getBlueprintActionDisabledReasons(blueprint, service("READ"), { canAdminister: false })
    ).toEqual({});
    expect(getBlueprintActionDisabledReasons(null, undefined, { canAdminister: false })).toEqual(
      {}
    );
  });
});

describe("getVisibleBlueprintActions", () => {
  const all: BlueprintActionAvailability = {
    download: true,
    share: true,
    rename: true,
    duplicate: true,
    delete: true,
    ...noDeletedActions,
  };

  it("orders buttons Download, Share and the menu Rename, Duplicate, Delete", () => {
    const { buttons, menuItems } = getVisibleBlueprintActions(all, "blueprint");
    expect(buttons.map((a) => a.id)).toEqual(["download", "share"]);
    expect(menuItems.map((a) => a.id)).toEqual(["rename", "duplicate", "delete"]);
  });

  it("leaves Download out on Home and hides unavailable actions", () => {
    const { buttons, menuItems } = getVisibleBlueprintActions(
      { ...all, rename: false, delete: false },
      "home"
    );
    expect(buttons).toEqual([]);
    expect(menuItems.map((a) => a.id)).toEqual(["share", "duplicate"]);
  });

  it("has no Check for updates: the Updates tab and a sheet's menu are where that is done", () => {
    expect(BLUEPRINT_ACTIONS.map((a) => a.label)).not.toContain("Check for updates");
    expect(BLUEPRINT_ACTIONS.map((a) => a.id as string)).not.toContain("checkForUpdates");
  });

  it("puts a separator above Delete and uses no ellipses in labels", () => {
    expect(BLUEPRINT_ACTIONS.find((a) => a.id === "delete")?.separatorBefore).toBe(true);
    expect(BLUEPRINT_ACTIONS.every((a) => !/[….]/.test(a.label))).toBe(true);
  });

  it("lists Restore then Delete permanently for a deleted blueprint, the latter on Home only", () => {
    const deletedActions: BlueprintActionAvailability = {
      download: false,
      share: false,
      rename: false,
      duplicate: false,
      delete: false,
      restore: true,
      deletePermanently: true,
    };
    expect(getVisibleBlueprintActions(deletedActions, "home").menuItems.map((a) => a.id)).toEqual([
      "restore",
      "deletePermanently",
    ]);
    expect(
      getVisibleBlueprintActions(deletedActions, "blueprint").menuItems.map((a) => a.id)
    ).toEqual(["restore"]);
    expect(BLUEPRINT_ACTIONS.find((a) => a.id === "deletePermanently")?.destructive).toBe(true);
  });
});

describe("separatorBeforeMenuItem", () => {
  const withSeparator = { separatorBefore: true } as BlueprintActionDefinition;
  it("skips the separator when the item is first in the visible menu", () => {
    expect(separatorBeforeMenuItem(withSeparator, 0)).toBe(false);
    expect(separatorBeforeMenuItem(withSeparator, 2)).toBe(true);
    expect(separatorBeforeMenuItem({} as BlueprintActionDefinition, 2)).toBe(false);
  });
});
