import type Konva from "konva";

import {
  type ArrangeAvailability,
  type ArrangeOp,
  getArrangeAvailability,
} from "../arrange/arrange";
import { LOCKED_REASON, allFrozen, buildNodeIndex } from "../lock/frozen";
import { selectionLock } from "../lock/selection";
import type { CogniteOrnate } from "../ornate";
import { isUserHidden } from "../visibility";

import { hasClipboardContent } from "./clipboard";

/**
 * The single predicate for "can this canvas action run right now?". The toolbar, the selection
 * menu, card headers, the right-click menu and the keyboard shortcuts all ask here, so they can
 * never disagree (lock, view-only, hidden and permission rules live in one place).
 */

export type CanvasAction = "copy" | "cut" | "paste" | "delete" | "lock" | "nudge" | ArrangeOp;

export type ActionAvailability = ArrangeAvailability;

export const VIEW_ONLY_REASON = "View only";
export const NOTHING_SELECTED_REASON = "Nothing selected";
export const NO_DELETE_PERMISSION_REASON = "No delete permission";
export const NOTHING_TO_PASTE_REASON = "Nothing copied yet";
export { NOT_LOCKABLE_REASON } from "../lock/selection";

export type ActionContext = {
  /** Whether the user may delete shapes in this blueprint. Defaults to true. */
  canDelete?: boolean;
};

const ENABLED: ActionAvailability = { enabled: true };
const disabled = (reason: string): ActionAvailability => ({ enabled: false, reason });

export function getActionAvailability(
  ornate: Pick<CogniteOrnate, "layers" | "readOnly">,
  nodes: readonly Konva.Node[],
  action: CanvasAction,
  ctx: ActionContext = {}
): ActionAvailability {
  if (action === "paste") {
    if (ornate.readOnly) return disabled(VIEW_ONLY_REASON);
    return hasClipboardContent() ? ENABLED : disabled(NOTHING_TO_PASTE_REASON);
  }

  const targetable = nodes.filter((n) => !isUserHidden(n));
  if (action === "copy") {
    return targetable.length > 0 ? ENABLED : disabled(NOTHING_SELECTED_REASON);
  }

  if (ornate.readOnly) return disabled(VIEW_ONLY_REASON);
  if (targetable.length === 0) return disabled(NOTHING_SELECTED_REASON);

  switch (action) {
    case "lock": {
      const { reason } = selectionLock(ornate, targetable);
      return reason ? disabled(reason) : ENABLED;
    }
    case "delete":
      // Locked items are not blocked here: the delete asks "Delete locked items?" first.
      return ctx.canDelete === false ? disabled(NO_DELETE_PERMISSION_REASON) : ENABLED;
    case "cut":
      if (ctx.canDelete === false) return disabled(NO_DELETE_PERMISSION_REASON);
      return allFrozen(targetable, buildNodeIndex(ornate)) ? disabled(LOCKED_REASON) : ENABLED;
    case "nudge":
      return allFrozen(targetable, buildNodeIndex(ornate)) ? disabled(LOCKED_REASON) : ENABLED;
    default:
      return getArrangeAvailability(ornate, targetable, action);
  }
}
