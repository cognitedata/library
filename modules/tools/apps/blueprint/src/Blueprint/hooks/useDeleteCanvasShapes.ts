import type Konva from "konva";
import { useCallback, useEffect, useRef } from "react";
import type { RefObject } from "react";
import { useSetRecoilState } from "recoil";

import {
  activeBlueprintAtom,
  pendingLockedDeleteAtom,
  pinnedAssetCardsAtom,
  pinnedTimeSeriesCardsAtom,
} from "@/Blueprint/state";
import { showHistoryStepToast } from "@/Blueprint/utils/toast-history";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import type { CogniteOrnate } from "@/ornate";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import {
  deleteSelectedShapes,
  lockedItemsToDelete,
} from "@/ornate/react/components/context-menu/controls/delete-selected-shapes";

export type DeleteCanvasShapesOptions = {
  /** Undo label; defaults to "Delete" (Cut passes "Cut"). */
  historyLabel?: string;
  /** Show the "Deleted N items - Undo" toast. Defaults to true. */
  toast?: boolean;
  /** Runs right before the nodes are removed, and not at all when the user cancels (Cut copies here). */
  beforeDelete?: () => void;
};

const TOAST_DURATION_MS = 6000;

const selectionKey = (ornate: CogniteOrnate): string =>
  ornate.transformer
    .nodes()
    .map((node) => node.id())
    .sort()
    .join("\u0000");

const pluralItems = (n: number) => `${n.toLocaleString()} item${n === 1 ? "" : "s"}`;

/**
 * The one delete entry point for UI code: selection button, card headers, the Delete key, Cut and
 * the right-click menu. Wraps `deleteSelectedShapes` and also closes pinned cards and the comment
 * panel for the removed shapes, then offers Undo in a toast. When the delete includes locked items
 * or a locked sheet, or would take locked items with it, it first asks (`DeleteLockedItemsDialog`)
 * and deletes nothing on Cancel.
 */
export function useDeleteCanvasShapes(
  ornateViewerRef: RefObject<CogniteOrnate | undefined>,
  onShapesDeleted?: (deletedKeys: ReadonlySet<string>) => void
) {
  const toast = useOptionalToast();

  const setBlueprint = useSetRecoilState(activeBlueprintAtom);
  const setPinnedCards = useSetRecoilState(pinnedAssetCardsAtom);
  const setPinnedTsCards = useSetRecoilState(pinnedTimeSeriesCardsAtom);
  const setPendingLockedDelete = useSetRecoilState(pendingLockedDeleteAtom);

  const unbindToastRef = useRef<() => void>();
  useEffect(() => () => unbindToastRef.current?.(), []);

  const closeCardsFor = useCallback(
    (deletedKeys: ReadonlySet<string>) => {
      setPinnedCards((prev) => prev.filter((c) => !deletedKeys.has(c.shapeId ?? "")));
      setPinnedTsCards((prev) => prev.filter((c) => !deletedKeys.has(c.shapeId ?? "")));
    },
    [setPinnedCards, setPinnedTsCards]
  );

  const remove = useCallback(
    (nodes: Konva.Node[], options: DeleteCanvasShapesOptions = {}) => {
      const ornate = ornateViewerRef.current;
      if (!ornate) return;
      options.beforeDelete?.();
      // Locked items were either accepted in the dialog or none are involved.
      const result = deleteSelectedShapes(nodes, ornate, setBlueprint, {
        historyLabel: options.historyLabel ?? HISTORY_LABELS.delete,
        deleteLocked: true,
      });
      if (result.removedCount === 0) return;

      closeCardsFor(result.deletedKeys);
      onShapesDeleted?.(result.deletedKeys);

      if (options.toast === false || !toast) return;
      const skipped = result.skippedLocked > 0 ? ` (${result.skippedLocked} locked kept)` : "";
      unbindToastRef.current?.();
      unbindToastRef.current = showHistoryStepToast({
        toast: {
          title: `Deleted ${pluralItems(result.removedCount)}${skipped}`,
          variant: "delete",
          duration: TOAST_DURATION_MS,
          action: { label: "Undo", onClick: () => ornate.history.undo() },
        },
        history: ornate.history,
        showToast: toast.showToast,
        hideToast: toast.hideToast,
      });
    },
    [ornateViewerRef, setBlueprint, closeCardsFor, onShapesDeleted, toast]
  );

  return useCallback(
    (nodes: Konva.Node[], options: DeleteCanvasShapesOptions = {}) => {
      const ornate = ornateViewerRef.current;
      if (!ornate) return;
      const { lockedCount, sheetCount, lockedSheetCount } = lockedItemsToDelete(nodes, ornate);
      if (lockedCount === 0 && lockedSheetCount === 0) {
        remove(nodes, options);
        return;
      }
      const openedWith = selectionKey(ornate);
      setPendingLockedDelete({
        lockedCount,
        sheetCount,
        lockedSheetCount,
        confirm: () => {
          // The dialog was shown for this selection. If it changed meanwhile the counts shown no
          // longer apply, so nothing is deleted; items already gone are left out.
          if (selectionKey(ornate) !== openedWith) return;
          const present = nodes.filter((node) => node.getStage() != null);
          if (present.length > 0) remove(present, options);
        },
      });
    },
    [ornateViewerRef, remove, setPendingLockedDelete]
  );
}
