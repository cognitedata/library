import type Konva from "konva";

import { isTimeSeriesChip } from "@/Blueprint/utils/annotation-targets";
import { VIEW_ONLY_REASON } from "@/ornate/actions/availability";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import { LOCKED_REASON, buildNodeIndex, isNodeFrozen } from "@/ornate/lock/frozen";
import type { CogniteOrnate } from "@/ornate/ornate";

/**
 * Whether a time series tag reads "<value> <unit>" is saved on the chip as `hideUnit: true`.
 * A chip without the attr shows its unit, so older blueprints are unchanged.
 */
export const TAG_HIDE_UNIT_ATTR = "hideUnit";

export const tagShowsUnit = (attrs: Konva.NodeConfig | undefined): boolean =>
  attrs?.[TAG_HIDE_UNIT_ATTR] !== true;

const chipsOf = (nodes: readonly Konva.Node[]): Konva.Node[] =>
  nodes.filter((node) => isTimeSeriesChip(node.attrs));

/** Customize's "On the tag" only exists for a selection that holds a time series chip. */
export const selectionHasTag = (nodes: readonly Konva.Node[]): boolean => chipsOf(nodes).length > 0;

/** The visibility the next change sets: hide while any selected tag shows its unit, else show. */
export const nextTagUnitVisibility = (nodes: readonly Konva.Node[]): boolean =>
  !chipsOf(nodes).some((node) => tagShowsUnit(node.attrs));

/** Same rules as the other edits: view-only blocks it, and so does a lock on every selected tag. */
export function tagUnitDisabledReason(
  ornate: Pick<CogniteOrnate, "layers" | "readOnly">,
  nodes: readonly Konva.Node[]
): string | undefined {
  if (ornate.readOnly) return VIEW_ONLY_REASON;
  const index = buildNodeIndex(ornate);
  const editable = chipsOf(nodes).some((node) => !isNodeFrozen(node, index));
  return editable ? undefined : LOCKED_REASON;
}

/**
 * Shows or hides the unit on the selected tags (other shapes are ignored; locked tags keep
 * theirs) as one undo step. Returns whether anything changed.
 */
export function setTagUnitVisibility(
  ornate: CogniteOrnate,
  nodes: readonly Konva.Node[],
  visible: boolean
): boolean {
  if (ornate.readOnly) return false;
  const index = buildNodeIndex(ornate);
  const changed = chipsOf(nodes).filter(
    (node) => !isNodeFrozen(node, index) && tagShowsUnit(node.attrs) !== visible
  );
  if (changed.length === 0) return false;
  for (const node of changed) {
    node.setAttr(TAG_HIDE_UNIT_ATTR, visible ? undefined : true);
    if (visible) delete node.attrs[TAG_HIDE_UNIT_ATTR];
  }
  ornate.emitSaveEvent({ history: visible ? HISTORY_LABELS.showUnit : HISTORY_LABELS.hideUnit });
  return true;
}
