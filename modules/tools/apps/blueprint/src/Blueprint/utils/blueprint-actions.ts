import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintDefinition, BlueprintReference } from "@/Blueprint/typings";
import { getShareCapabilities } from "@/Blueprint/utils/share-capabilities";
import {
  IconCopy,
  IconDownload,
  IconPencil,
  IconRestore,
  IconShare2,
  IconTrash,
  IconTrashX,
  type TablerIcon,
} from "@tabler/icons-react";

export type BlueprintActionId =
  | "download"
  | "share"
  | "rename"
  | "duplicate"
  | "delete"
  | "restore"
  | "deletePermanently";

export type BlueprintActionPlace = "home" | "blueprint";

export type BlueprintActionPlacement = "button" | "menu";

export type BlueprintActionDefinition = {
  id: BlueprintActionId;
  label: string;
  icon: TablerIcon;
  /**
   * An icon button next to the three-dot button, or an item inside its menu.
   * Give one value per place when the places differ.
   */
  placement: BlueprintActionPlacement | Record<BlueprintActionPlace, BlueprintActionPlacement>;
  /** Places that offer it; Download needs the loaded blueprint, so only a blueprint offers it. */
  places: readonly BlueprintActionPlace[];
  /** A separator is drawn above this menu item. */
  separatorBefore?: boolean;
  destructive?: boolean;
};

/** Left to right: the buttons, then the menu items top to bottom. Home and a blueprint render from this. */
export const BLUEPRINT_ACTIONS: readonly BlueprintActionDefinition[] = [
  {
    id: "download",
    label: "Download",
    icon: IconDownload,
    placement: "button",
    places: ["blueprint"],
  },
  {
    id: "share",
    label: "Share",
    icon: IconShare2,
    placement: { home: "menu", blueprint: "button" },
    places: ["home", "blueprint"],
  },
  {
    id: "rename",
    label: "Rename",
    icon: IconPencil,
    placement: "menu",
    places: ["home", "blueprint"],
  },
  {
    id: "duplicate",
    label: "Duplicate",
    icon: IconCopy,
    placement: "menu",
    places: ["home", "blueprint"],
  },
  {
    id: "delete",
    label: "Delete",
    icon: IconTrash,
    placement: "menu",
    places: ["home", "blueprint"],
    separatorBefore: true,
    destructive: true,
  },
  // Only for blueprints in Recently deleted; every action above is hidden for them.
  {
    id: "restore",
    label: "Restore",
    icon: IconRestore,
    placement: "menu",
    places: ["home", "blueprint"],
  },
  {
    id: "deletePermanently",
    label: "Delete permanently",
    icon: IconTrashX,
    placement: "menu",
    places: ["home"],
    separatorBefore: true,
    destructive: true,
  },
];

export type BlueprintActionAvailability = Record<BlueprintActionId, boolean>;

/** Which actions the user may use; the ones they can't are hidden, not disabled. */
export function getBlueprintActionAvailability(
  blueprint: BlueprintReference | BlueprintDefinition | null | undefined,
  blueprintService: Pick<IBlueprintService, "isOwner" | "getAccessRights"> | undefined,
  options: { canEdit: boolean; canAdminister: boolean; place: BlueprintActionPlace }
): BlueprintActionAvailability {
  const { canEdit, canAdminister, place } = options;
  const none: BlueprintActionAvailability = {
    download: false,
    share: false,
    rename: false,
    duplicate: false,
    delete: false,
    restore: false,
    deletePermanently: false,
  };
  if (!blueprint) return none;
  const accessRights = blueprintService?.getAccessRights?.(blueprint);
  const canWrite = accessRights === "WRITE" && canEdit;
  if (blueprint.isArchived === true) {
    // Whoever could delete it can restore it. Delete permanently is shown to every editor and
    // disabled for all but the owner and superusers (see `getBlueprintActionDisabledReasons`).
    return { ...none, restore: canWrite, deletePermanently: canEdit };
  }
  return {
    ...none,
    download: place === "blueprint",
    share: getShareCapabilities(blueprint, blueprintService, canAdminister).canOpenShare && canEdit,
    rename: canWrite,
    duplicate: canEdit && accessRights !== "NONE",
    delete: canWrite,
  };
}

export const DELETE_PERMANENTLY_NOT_ALLOWED =
  "Only the owner or a superuser can delete it permanently";

/** Why an offered action is disabled; such actions are shown with this reason. */
export function getBlueprintActionDisabledReasons(
  blueprint: BlueprintReference | BlueprintDefinition | null | undefined,
  blueprintService: Pick<IBlueprintService, "isOwner"> | undefined,
  options: { canAdminister: boolean }
): Partial<Record<BlueprintActionId, string>> {
  if (blueprint?.isArchived !== true) return {};
  const isOwner = blueprintService?.isOwner?.(blueprint) === true;
  return isOwner || options.canAdminister
    ? {}
    : { deletePermanently: DELETE_PERMANENTLY_NOT_ALLOWED };
}

/** The actions to draw for a place, in order, with the unavailable ones left out. */
export function getVisibleBlueprintActions(
  availability: BlueprintActionAvailability,
  place: BlueprintActionPlace
): { buttons: BlueprintActionDefinition[]; menuItems: BlueprintActionDefinition[] } {
  const visible = BLUEPRINT_ACTIONS.filter(
    (action) => action.places.includes(place) && availability[action.id]
  );
  const placementIn = (action: BlueprintActionDefinition): BlueprintActionPlacement =>
    typeof action.placement === "string" ? action.placement : action.placement[place];
  return {
    buttons: visible.filter((action) => placementIn(action) === "button"),
    menuItems: visible.filter((action) => placementIn(action) === "menu"),
  };
}

/** A separator goes above a menu item that asks for one, unless it is first in the visible menu. */
export function separatorBeforeMenuItem(action: BlueprintActionDefinition, index: number): boolean {
  return action.separatorBefore === true && index > 0;
}
