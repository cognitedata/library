import { makeBlueprintDefinition } from "@/test-utils/factories";
import { describe, expect, it } from "vitest";

import {
  LOADING_BLUEPRINT_REASON,
  NOT_IN_EDITOR_GROUP_REASON,
  NO_EDIT_ACCESS_REASON,
  SHARED_VIEW_ONLY_REASON,
  SIGNING_IN_REASON,
  getEditAccess,
} from "./getEditAccess";

const blueprint = makeBlueprintDefinition();
const serviceWith = (access: "WRITE" | "READ" | "NONE", owner = false) => ({
  getAccessRights: () => access,
  isOwner: () => owner,
});

describe("getEditAccess", () => {
  it("says the user is still signing in while there is no service", () => {
    expect(getEditAccess({ role: "viewer" }, blueprint, undefined).reason).toBe(SIGNING_IN_REASON);
  });

  it("names the editor group when the app role cannot edit", () => {
    const result = getEditAccess({ role: "viewer" }, blueprint, serviceWith("WRITE"));
    expect(result).toMatchObject({ canEdit: false, reason: NOT_IN_EDITOR_GROUP_REASON });
  });

  it("waits for the blueprint before judging access", () => {
    expect(getEditAccess({ role: "editor" }, undefined, serviceWith("WRITE")).reason).toBe(
      LOADING_BLUEPRINT_REASON
    );
  });

  it("explains a read-only share and a missing share", () => {
    expect(getEditAccess({ role: "editor" }, blueprint, serviceWith("READ")).reason).toBe(
      SHARED_VIEW_ONLY_REASON
    );
    expect(getEditAccess({ role: "editor" }, blueprint, serviceWith("NONE")).reason).toBe(
      NO_EDIT_ACCESS_REASON
    );
  });

  it("allows editors and superusers with WRITE and reports the inputs for debugging", () => {
    const result = getEditAccess({ role: "editor" }, blueprint, serviceWith("WRITE", true));
    expect(result).toEqual({
      canEdit: true,
      detail: { role: "editor", owner: true, access: "WRITE" },
    });
    expect(getEditAccess({ role: "superuser" }, blueprint, serviceWith("WRITE")).canEdit).toBe(
      true
    );
  });
});
