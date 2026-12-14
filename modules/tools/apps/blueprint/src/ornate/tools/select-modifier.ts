import { isMacPlatform } from "../shortcuts/registry";

type ModifierEvent = Pick<MouseEvent, "shiftKey" | "metaKey" | "ctrlKey">;

/**
 * A click that edits the selection instead of replacing it: Shift, or the platform modifier
 * (Cmd on Mac, Ctrl elsewhere). Ctrl-click on a Mac is a right click, so it never counts there.
 */
export function isAdditiveSelectEvent(
  evt: Partial<ModifierEvent> | undefined,
  mac: boolean = isMacPlatform()
): boolean {
  if (!evt) return false;
  if (evt.shiftKey) return true;
  return mac ? evt.metaKey === true : evt.ctrlKey === true;
}
