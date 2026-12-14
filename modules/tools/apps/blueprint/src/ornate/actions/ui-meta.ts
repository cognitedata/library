import { tooltipWithReason } from "@/components/tooltipWithReason";
import type { ReactNode } from "react";
import { ARRANGE_LABELS } from "../arrange/arrange";
import { HISTORY_LABELS } from "../history/labels";
import { SHORTCUTS, type ShortcutId, withShortcut } from "../shortcuts/registry";

import type { ActionAvailability, CanvasAction } from "./availability";

/**
 * What every canvas action looks like in the UI - one name, one icon, one shortcut, one undo
 * label per action, shared by the toolbar, the selection menu, card headers and the right-click
 * menu. (Enabled/disabled rules live in `availability.ts`.)
 */

export type UiAction =
  | CanvasAction
  | "undo"
  | "redo"
  | "unlock"
  | "arrange"
  | "selectAll"
  | "recenter";

type ActionUi = {
  name: string;
  icon: string;
  shortcut?: ShortcutId;
  /** Undo-step label recorded when the action runs. */
  historyLabel?: string;
};

export const ACTION_UI: Record<UiAction, ActionUi> = {
  undo: { name: SHORTCUTS.undo.name, icon: "Undo", shortcut: "undo" },
  redo: { name: SHORTCUTS.redo.name, icon: "Redo", shortcut: "redo" },
  copy: { name: SHORTCUTS.copy.name, icon: "Copy", shortcut: "copy" },
  cut: { name: SHORTCUTS.cut.name, icon: "Cut", shortcut: "cut", historyLabel: HISTORY_LABELS.cut },
  paste: {
    name: SHORTCUTS.paste.name,
    icon: "Paste",
    shortcut: "paste",
    historyLabel: HISTORY_LABELS.paste,
  },
  delete: {
    name: SHORTCUTS.delete.name,
    icon: "Delete",
    shortcut: "delete",
    historyLabel: HISTORY_LABELS.delete,
  },
  lock: { name: "Lock", icon: "Lock", historyLabel: HISTORY_LABELS.lock },
  unlock: { name: "Unlock", icon: "Unlock", historyLabel: HISTORY_LABELS.unlock },
  nudge: {
    name: SHORTCUTS.nudge.name,
    icon: "Move",
    shortcut: "nudge",
    historyLabel: HISTORY_LABELS.nudge,
  },
  selectAll: { name: SHORTCUTS.selectAll.name, icon: "Select", shortcut: "selectAll" },
  recenter: { name: SHORTCUTS.recenter.name, icon: "Recenter", shortcut: "recenter" },
  arrange: { name: "Arrange", icon: "Arrange" },
  forward: {
    name: ARRANGE_LABELS.forward,
    icon: "BringForward",
    shortcut: "forward",
    historyLabel: ARRANGE_LABELS.forward,
  },
  backward: {
    name: ARRANGE_LABELS.backward,
    icon: "SendBackward",
    shortcut: "backward",
    historyLabel: ARRANGE_LABELS.backward,
  },
  front: {
    name: ARRANGE_LABELS.front,
    icon: "BringToFront",
    shortcut: "front",
    historyLabel: ARRANGE_LABELS.front,
  },
  back: {
    name: ARRANGE_LABELS.back,
    icon: "SendToBack",
    shortcut: "back",
    historyLabel: ARRANGE_LABELS.back,
  },
};

/** "Name (shortcut)", or the name over the reason (`tooltipWithReason`) when the action is unavailable. */
export function getActionTooltip(action: UiAction, availability?: ActionAvailability): ReactNode {
  const ui = ACTION_UI[action];
  if (availability && !availability.enabled) return tooltipWithReason(ui.name, availability.reason);
  return withShortcut(ui.name, ui.shortcut);
}
