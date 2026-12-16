import { isDiagramAnnotationBox, isTimeSeriesChip } from "@/Blueprint/utils/annotation-targets";
import type Konva from "konva";
import { moveOverlayToBandTop, restackDecorationsOf } from "./arrange/arrange";
import { HISTORY_LABELS } from "./history/labels";
import {
  type NodeIndex,
  attachmentSheet,
  buildNodeIndex,
  isNodeFrozen,
  reportFrozenSelection,
} from "./lock/frozen";
import type { CogniteOrnate } from "./ornate";

/**
 * Returns the host ID this node is attached to, if any:
 * - `parentFileId` or `parentAssetShapeId` for annotation rects and overlays
 * - `wrapsFileId` for document drawing wrapper groups
 */
export function getAttachmentHostId(node: Konva.Node): string | undefined {
  const host =
    node.attrs?.parentFileId ?? node.attrs?.parentAssetShapeId ?? node.attrs?.wrapsFileId;
  if (host === undefined || host === null || host === "") return undefined;
  return String(host);
}

export function attachmentDisabledReason(node: Konva.Node, index: NodeIndex) {
  if (isDiagramAnnotationBox(node.attrs)) return "Annotation boxes belong to their sheet";
  if (node.attrs.parentAssetShapeId) return "Time series boxes follow their asset";
  if (isNodeFrozen(node, index)) return "Locked — unlock to edit";
  return undefined;
}

function moveWithoutTransforming(node: Konva.Node, parent: Konva.Container) {
  if (node.getParent() === parent) return;
  const transform = parent
    .getAbsoluteTransform()
    .copy()
    .invert()
    .multiply(node.getAbsoluteTransform());
  // Konva composes offset after scale and rotation; decomposition otherwise loses the pivot.
  transform.translate(node.offsetX(), node.offsetY());
  node.moveTo(parent);
  node.setAttrs(transform.decompose());
  node.setAttr("zOrder", undefined);
}

export function changeAttachment(
  ornate: CogniteOrnate,
  node: Konva.Node,
  sheetId: string
): boolean {
  if (ornate.readOnly || node.attrs.type === "FILE_URL") return false;
  const index = buildNodeIndex(ornate);
  const sheet = index.get(sheetId)?.find((n) => n.attrs.type === "FILE_URL");
  if (sheetId && !sheet) return false;
  if (isNodeFrozen(node, index) || sheet?.attrs.locked === true) {
    reportFrozenSelection(ornate, sheet?.attrs.locked ? [sheet] : [node]);
    return false;
  }
  if (
    attachmentDisabledReason(node, index) ||
    (attachmentSheet(node, index)?.id() ?? "") === sheetId
  )
    return false;
  const chip = isTimeSeriesChip(node.attrs);
  const parent = sheet && !chip ? ornate.getOrCreateDrawingWrapper(sheetId) : ornate.layers.main;
  moveWithoutTransforming(node, parent);
  node.setAttr("groupId", !chip && sheet ? sheetId : undefined);
  node.setAttr("parentFileId", chip && sheet ? sheetId : undefined);
  node.setAttr("pageNumber", undefined);
  const raiseAboveSheet = (overlay: Konva.Node) => {
    // An overlay keeps its layer, so its old band key is stale and the sheet may be stacked above it.
    overlay.setAttr("zOrder", undefined);
    moveOverlayToBandTop(overlay);
    restackDecorationsOf(overlay, ornate.layers.main);
  };
  if (chip && sheet) raiseAboveSheet(node);
  // Chips live on the main layer: the sheet cascade uses their redundant document reference.
  for (const candidates of index.values()) {
    for (const child of candidates) {
      if (child.attrs.parentAssetShapeId !== node.id()) continue;
      child.setAttr("parentFileId", sheet?.id());
      child.setAttr("pageNumber", undefined);
      if (sheet) raiseAboveSheet(child);
    }
  }
  restackDecorationsOf(node, ornate.layers.main);
  ornate.transformer.forceUpdate();
  ornate.emitSaveEvent({ history: HISTORY_LABELS.attachment });
  return true;
}
