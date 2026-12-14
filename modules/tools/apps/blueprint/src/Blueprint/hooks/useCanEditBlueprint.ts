import type { BlueprintDefinition, BlueprintReference } from "@/Blueprint/typings";
import { shortcutDebugLog } from "@/utils/debug-shortcuts";
import { useEffect } from "react";

import { useServiceContext } from "../providers/ServiceProvider";

import { type EditAccess, getEditAccess } from "./getEditAccess";
import { useAppRole } from "./useAppRole";

/**
 * Whether the current user may edit a blueprint (app role + blueprint WRITE access), and the
 * reason when not.
 */
export function useEditAccess(
  blueprint?: BlueprintDefinition | BlueprintReference | null
): EditAccess {
  const { role } = useAppRole();
  const { blueprintService } = useServiceContext();
  return getEditAccess({ role }, blueprint, blueprintService);
}

/** Logs why edit access is off, once per change, when shortcut debugging is on. */
export function useEditAccessDebugLog(access: EditAccess): void {
  const { canEdit, reason, detail } = access;
  useEffect(() => {
    if (canEdit) return;
    shortcutDebugLog(
      `edit access off: ${reason} (role=${detail.role ?? "none"}, owner=${detail.owner}, access=${detail.access ?? "unchecked"})`
    );
  }, [canEdit, reason, detail.role, detail.owner, detail.access]);
}

export function useCanEditBlueprint(
  blueprint?: BlueprintDefinition | BlueprintReference | null
): boolean {
  return useEditAccess(blueprint).canEdit;
}
