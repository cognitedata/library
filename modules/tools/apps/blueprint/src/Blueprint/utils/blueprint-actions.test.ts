import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { makeBlueprintReference } from "@/test-utils/factories";
import { describe, expect, it } from "vitest";
import {
  DELETE_PERMANENTLY_NOT_ALLOWED,
  getBlueprintActionAvailability,
  getBlueprintActionDisabledReasons,
  getVisibleBlueprintActions,
} from "./blueprint-actions";

function service(access: "WRITE" | "READ" | "NONE", isOwner = false) {
  return { getAccessRights: () => access, isOwner: () => isOwner } as unknown as Pick<
    IBlueprintService,
    "isOwner" | "getAccessRights"
  >;
}

const blueprint = makeBlueprintReference({ externalId: "bp-1", name: "Plant" });

describe("blueprint-actions", () => {
  it("computes availability by access level, edit role, and place", () => {
    expect(
      getBlueprintActionAvailability(blueprint, service("WRITE", true), {
        canEdit: true,
        canAdminister: false,
        place: "blueprint",
      })
    ).toMatchObject({ download: true, share: true, rename: true, duplicate: true, delete: true });

    expect(
      getBlueprintActionAvailability(blueprint, service("READ"), {
        canEdit: true,
        canAdminister: false,
        place: "home",
      })
    ).toMatchObject({ download: false, share: false, duplicate: true, delete: false });

    const viewer = getBlueprintActionAvailability(blueprint, service("WRITE", true), {
      canEdit: false,
      canAdminister: false,
      place: "home",
    });
    expect(Object.values(viewer).some(Boolean)).toBe(false);
  });

  it("handles Recently deleted actions and permanent delete disabled reason", () => {
    const deleted = makeBlueprintReference({ externalId: "bp-del", isArchived: true });
    const avail = getBlueprintActionAvailability(deleted, service("WRITE", false), {
      canEdit: true,
      canAdminister: false,
      place: "home",
    });
    expect(getVisibleBlueprintActions(avail, "home").menuItems.map((a) => a.id)).toEqual([
      "restore",
      "deletePermanently",
    ]);
    expect(
      getBlueprintActionDisabledReasons(deleted, service("WRITE", false), { canAdminister: false })
    ).toEqual({ deletePermanently: DELETE_PERMANENTLY_NOT_ALLOWED });
    expect(
      getBlueprintActionDisabledReasons(deleted, service("WRITE", true), { canAdminister: false })
    ).toEqual({});
  });
});
