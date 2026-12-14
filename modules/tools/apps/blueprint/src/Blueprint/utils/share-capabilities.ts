import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintDefinition, BlueprintReference } from "@/Blueprint/typings";

export type ShareCapabilities = {
  /** Owner or superuser. */
  canManageVisibility: boolean;
  /** Owner or superuser. */
  canRemovePeople: boolean;
  /** Anyone with edit access. */
  canAddPeople: boolean;
  /** Whether the share box is offered at all. */
  canOpenShare: boolean;
};

/** Who may change what in the share box; the same rules wherever the box is opened from. */
export function getShareCapabilities(
  blueprint: BlueprintReference | BlueprintDefinition | null | undefined,
  service: Pick<IBlueprintService, "isOwner" | "getAccessRights"> | undefined,
  canAdminister: boolean
): ShareCapabilities {
  if (!blueprint || !service) {
    return {
      canManageVisibility: false,
      canRemovePeople: false,
      canAddPeople: false,
      canOpenShare: false,
    };
  }
  const isOwner = service.isOwner?.(blueprint) === true;
  const canWrite = service.getAccessRights?.(blueprint) === "WRITE";
  const canManage = isOwner || canAdminister;
  return {
    canManageVisibility: canManage,
    canRemovePeople: canManage,
    canAddPeople: canWrite,
    canOpenShare: canWrite || canManage,
  };
}
