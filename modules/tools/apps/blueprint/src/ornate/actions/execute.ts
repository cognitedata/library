import type Konva from "konva";

import {
  ARRANGE_LABELS,
  type ArrangeOp,
  type ArrangeResult,
  arrangeNodes,
} from "../arrange/arrange";
import { getAttachmentHostId } from "../attachment";
import { HISTORY_LABELS } from "../history/labels";
import { buildNodeIndex, partitionFrozen } from "../lock/frozen";
import { selectionLock } from "../lock/selection";
import type { CogniteOrnate } from "../ornate";
import { isUserHidden } from "../visibility";

import { copyNodes, pasteClipboard } from "./clipboard";
import { nudgeNodes } from "./nudge";

/**
 * Canvas actions that mutate or inspect the canvas, each recording exactly one undo step (named
 * with the same label the menus and tooltips use). Callers check `getActionAvailability` first;
 * these functions are also safe to call when the action turns out to be a no-op.
 */

export function executeArrange(
  ornate: CogniteOrnate,
  nodes: readonly Konva.Node[],
  op: ArrangeOp
): ArrangeResult {
  const result = arrangeNodes(
    ornate,
    nodes.filter((n) => !isUserHidden(n)),
    op
  );
  if (result.changed) ornate.emitSaveEvent({ history: ARRANGE_LABELS[op] });
  return result;
}

/** Nudge by a screen-pixel delta. Returns true when something moved. */
export function executeNudge(
  ornate: CogniteOrnate,
  nodes: readonly Konva.Node[],
  screenDx: number,
  screenDy: number
): boolean {
  const moved = nudgeNodes(ornate, nodes, screenDx, screenDy);
  if (moved.length === 0) return false;
  ornate.emitSaveEvent({ history: HISTORY_LABELS.nudge });
  return true;
}

export function executeCopy(
  ornate: CogniteOrnate,
  nodes: readonly Konva.Node[],
  options: { fromCut?: boolean } = {}
): number {
  return copyNodes(
    ornate,
    nodes.filter((n) => !isUserHidden(n)),
    options
  );
}

export function executeToggleLock(ornate: CogniteOrnate, nodes: readonly Konva.Node[]): boolean {
  if (ornate.readOnly) return false;
  const { eligible, unlock } = selectionLock(ornate, nodes);
  if (eligible.length === 0) return false;
  const lock = !unlock;
  for (const n of eligible) n.setAttr("locked", lock);
  // Re-apply drag/resize flags for the new lock state.
  ornate.transformer.setSelectedNodes(ornate.transformer.nodes() as never);
  ornate.emitSaveEvent({ history: lock ? HISTORY_LABELS.lock : HISTORY_LABELS.unlock });
  return lock;
}

/** Copy, then remove the copied (non-frozen) nodes as one "Cut" undo step. */
export function executeCut(
  ornate: CogniteOrnate,
  nodes: readonly Konva.Node[],
  deleteNodes: (
    nodes: Konva.Node[],
    opts: { historyLabel: string; toast: false; beforeDelete: () => void }
  ) => void
): void {
  const { movable } = partitionFrozen([...nodes], buildNodeIndex(ornate));
  if (movable.length === 0) return;
  deleteNodes(movable, {
    historyLabel: HISTORY_LABELS.cut,
    toast: false,
    // After the user accepted any locked-item prompt, so a cancelled Cut leaves the clipboard alone.
    beforeDelete: () => executeCopy(ornate, movable, { fromCut: true }),
  });
}

/** Paste, select what was pasted and record the step. Returns the pasted nodes. */
export function executePaste(ornate: CogniteOrnate, at?: { x: number; y: number }): Konva.Node[] {
  const pasted = pasteClipboard(ornate, { at });
  if (pasted.length === 0) return [];
  ornate.transformer.setSelectedNodes(pasted as never);
  ornate.emitSaveEvent({ history: HISTORY_LABELS.paste });
  return pasted;
}

/** Top-level units: documents and standalone shapes - not the annotation overlays attached to them. */
export function getSelectAllTargets(ornate: Pick<CogniteOrnate, "layers">): Konva.Node[] {
  return ornate.layers.main.getChildren().filter((n) => {
    if (n.attrs.preventSerialize || n.attrs.unselectable === true) return false;
    if (n.attrs.type === undefined || n.attrs.type === "" || n.attrs.type === "GROUP") return false;
    if (isUserHidden(n)) return false;
    return getAttachmentHostId(n) === undefined;
  });
}

export function executeSelectAll(ornate: CogniteOrnate): Konva.Node[] {
  const targets = getSelectAllTargets(ornate);
  if (targets.length === 0) return [];
  ornate.transformer.setSelectedNodes(targets as never);
  return targets;
}
