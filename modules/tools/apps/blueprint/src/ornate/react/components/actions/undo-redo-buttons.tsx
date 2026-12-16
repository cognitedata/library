import { useSyncExternalStore } from "react";

import { VIEW_ONLY_REASON } from "@/ornate/actions/availability";
import { ACTION_UI } from "@/ornate/actions/ui-meta";
import type { CanvasHistory } from "@/ornate/history/canvas-history";
import { withShortcut } from "@/ornate/shortcuts/registry";

import { ActionIconButton } from "./action-ui";

const lower = (label: string) => label.charAt(0).toLowerCase() + label.slice(1);

/** Undo / Redo pair for the tool dock. Tooltips: "Nothing to undo" / "Nothing to redo" when empty ("View only" for viewers), "Undo move (⌘Z)" when a step exists; one line, to the right. */
export function UndoRedoButtons({ history }: { history: CanvasHistory }) {
  const state = useSyncExternalStore(history.subscribe, history.getState, history.getState);
  const undoTip = state.canUndo
    ? withShortcut(`${ACTION_UI.undo.name} ${lower(state.undoLabel ?? "")}`.trim(), "undo")
    : history.enabled
      ? "Nothing to undo"
      : VIEW_ONLY_REASON;
  const redoTip = state.canRedo
    ? withShortcut(`${ACTION_UI.redo.name} ${lower(state.redoLabel ?? "")}`.trim(), "redo")
    : history.enabled
      ? "Nothing to redo"
      : VIEW_ONLY_REASON;
  return (
    <>
      <ActionIconButton
        action="undo"
        availability={state.canUndo ? { enabled: true } : { enabled: false, reason: "" }}
        tooltip={undoTip}
        tooltipPosition="right"
        nowrap
        onClick={() => history.undo()}
      />
      <ActionIconButton
        action="redo"
        availability={state.canRedo ? { enabled: true } : { enabled: false, reason: "" }}
        tooltip={redoTip}
        tooltipPosition="right"
        nowrap
        onClick={() => history.redo()}
      />
    </>
  );
}
