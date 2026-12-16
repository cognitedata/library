import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintDefinition, BlueprintReference, User } from "@/Blueprint/typings";

export type EditAccess = {
  canEdit: boolean;
  /** Why editing is off. Undefined when `canEdit`. */
  reason?: string;
  /** Raw inputs, for the shortcut debug log. */
  detail: { role?: User["role"]; owner: boolean; access?: string };
};

export const SIGNING_IN_REASON = "Signing in…";
export const LOADING_BLUEPRINT_REASON = "Opening blueprint…";
export const NOT_IN_EDITOR_GROUP_REASON = "Your account isn't in an editor group";
export const SHARED_VIEW_ONLY_REASON = "Shared with you as view only";
export const NO_EDIT_ACCESS_REASON = "No edit access";
export const PREVIEW_AS_VIEWER_REASON = "Previewing as viewer";

export const DEV_ROLE_OVERRIDE_KEY = "blueprint.devRoleOverride";

function isPreviewingAsViewer(): boolean {
  if (!import.meta.env.DEV) return false;
  try {
    return window.localStorage?.getItem(DEV_ROLE_OVERRIDE_KEY) === "viewer";
  } catch {
    return false;
  }
}

/**
 * Whether the user may edit a blueprint, and if not, why: the app role (editor group) and the
 * blueprint's own WRITE access must both hold. The reason is shown in the top bar and in the
 * shortcut hint, so "nothing happens" always has an answer.
 */
export function getEditAccess(
  user: Pick<User, "role">,
  blueprint: BlueprintDefinition | BlueprintReference | null | undefined,
  service:
    | (Pick<IBlueprintService, "getAccessRights"> & Partial<Pick<IBlueprintService, "isOwner">>)
    | undefined
): EditAccess {
  const role = user.role;
  const owner = Boolean(blueprint && service?.isOwner?.(blueprint));
  const detail = { role, owner } as EditAccess["detail"];
  const denied = (reason: string): EditAccess => ({ canEdit: false, reason, detail });

  // The service exists only once the user has signed in.
  if (!service) return denied(SIGNING_IN_REASON);
  if (role !== "editor" && role !== "superuser") {
    return denied(isPreviewingAsViewer() ? PREVIEW_AS_VIEWER_REASON : NOT_IN_EDITOR_GROUP_REASON);
  }
  if (!blueprint) return denied(LOADING_BLUEPRINT_REASON);

  const access = service.getAccessRights(blueprint);
  detail.access = access;
  if (access === "WRITE") return { canEdit: true, detail };
  return denied(access === "READ" ? SHARED_VIEW_ONLY_REASON : NO_EDIT_ACCESS_REASON);
}
