import { destroyRelationBadgesForShapeNodes } from "@/Blueprint/Blueprint/relation-badge-canvas";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import {
  createDiagramAnnotationRect,
  diagramAnnotationBoundsOnSheet,
  getSuppressedDiagramAnnotationIdsForFile,
  inheritedAnnotationRuleGroups,
  isDiagramAnnotationShape,
  isDiagramAnnotationSuppressed,
  stampAnnotationLinkAttrs,
} from "@/Blueprint/utils/annotation-canvas";
import { resolveAssetTaggedRuleGroupIds } from "@/Blueprint/utils/getBulkRuleGroupIds";
import { konvaNodeRuleKey, ruleEvalShapeKeyCandidates } from "@/Blueprint/utils/rule-shape-keys";
import { destroyDecorationsForHosts } from "@/ornate/arrange/arrange";
import { buildNodeIndex, isNodeFrozen } from "@/ornate/lock/frozen";
import type { CogniteOrnate } from "@/ornate/ornate";
import type { OrnateShapeConfig } from "@/ornate/shapes/types";
import type Konva from "konva";
import type { Node } from "konva/lib/Node";

import {
  type SheetAnnotationDiff,
  annotationPage,
  canvasNodeIds,
  diagramRectIdCandidates,
} from "./annotation-diff";
import { recordAnnotation, recordAnnotationAsset, recordAnnotationBox } from "./annotation-record";
import type { AppliedSheetUpdate, LinkChange, ShapeRuleGroups, UpdateApplyContext } from "./types";

export const ASSET_LINK_ATTR = "coreAssetExternalId";

export function linkOf(node: Konva.Node, linkAttr = ASSET_LINK_ATTR): string | undefined {
  const value: unknown = node.getAttr(linkAttr);
  const text = value === undefined || value === null ? "" : String(value).trim();
  return text || undefined;
}

const isOrnateShapeNode = (node: Konva.Node): node is Node<OrnateShapeConfig> =>
  typeof node.getAttr("id") === "string";

/**
 * Takes boxes CDF no longer has off the canvas like a delete does, but without tombstones (the user
 * did not hide them) and without the delete's cascade to shapes the user added or linked. Their
 * comments stay. Returns the rule keys of the removed boxes.
 */
export function removeDiagramAnnotationBoxes(
  ornate: CogniteOrnate,
  boxes: readonly Konva.Node[]
): string[] {
  if (boxes.length === 0) return [];
  const keys = new Set<string>();
  for (const box of boxes) {
    for (const key of ruleEvalShapeKeyCandidates(box)) if (key) keys.add(key);
  }
  destroyRelationBadgesForShapeNodes(ornate.stage, boxes, ruleEvalShapeKeyCandidates);
  destroyDecorationsForHosts(ornate, boxes);
  const removing = new Set(boxes);
  const selected = ornate.transformer.nodes();
  if (selected.some((node) => removing.has(node))) {
    ornate.transformer.setSelectedNodes(
      selected.filter((node) => !removing.has(node)).filter(isOrnateShapeNode)
    );
  }
  for (const box of boxes) box.destroy();
  return [...keys];
}

/** Drops the groups tagged with the old asset and adds the ones tagged with the new asset. */
export function swapAssetRuleGroups(
  blueprint: Pick<BlueprintDefinition, "ruleGroups">,
  current: readonly string[] | undefined,
  before: string | undefined,
  after: string | undefined
): string[] {
  const dropped = new Set(before ? resolveAssetTaggedRuleGroupIds(blueprint, before) : []);
  const next = (current ?? []).filter((id) => !dropped.has(id));
  for (const id of after ? resolveAssetTaggedRuleGroupIds(blueprint, after) : []) {
    if (!next.includes(id)) next.push(id);
  }
  return next;
}

/**
 * Applies one sheet's annotation changes to the live canvas. Changes the canvas no longer
 * matches (the box or sheet is gone, the annotation was removed by the user) are skipped, and so
 * are locked sheets and individually locked boxes (counted in `skippedLockedBoxes`).
 */
export function applySheetAnnotationDiff(
  { ornate, blueprint }: UpdateApplyContext,
  sheetId: string,
  diff: SheetAnnotationDiff
): AppliedSheetUpdate {
  const mainLayer = ornate.layers.main;
  const sheet = mainLayer.findOne(
    (node: Konva.Node) => node.attrs.type === "FILE_URL" && node.id() === sheetId
  );
  const frozen = buildNodeIndex(ornate);
  if (!sheet || isNodeFrozen(sheet, frozen)) {
    return { touchedKeys: [], removedKeys: [], linkChanges: [] };
  }
  const boxes = new Map<string, Konva.Node>();
  for (const node of mainLayer.find(
    (candidate: Konva.Node) =>
      isDiagramAnnotationShape(candidate) && String(candidate.getAttr("parentFileId")) === sheetId
  )) {
    boxes.set(konvaNodeRuleKey(node), node);
  }

  const lockedBoxes = new Set<Konva.Node>();
  const unlocked = (node: Konva.Node | undefined): node is Konva.Node => {
    if (!node) return false;
    if (!isNodeFrozen(node, frozen)) return true;
    lockedBoxes.add(node);
    return false;
  };

  const removedKeys = removeDiagramAnnotationBoxes(
    ornate,
    diff.removed.map((box) => boxes.get(box.id)).filter(unlocked)
  );

  const touched = new Set<Konva.Node>();
  const linkChanges: LinkChange[] = [];
  for (const { box, annotation } of diff.assetChanged) {
    const node = boxes.get(box.id);
    if (!unlocked(node) || !node.getStage()) continue;
    const before = linkOf(node);
    stampAnnotationLinkAttrs(node, annotation);
    recordAnnotationAsset(node, annotation);
    linkChanges.push({
      shapeKey: konvaNodeRuleKey(node),
      linkAttr: ASSET_LINK_ATTR,
      before,
      after: linkOf(node),
    });
    touched.add(node);
  }

  for (const { box, annotation } of diff.moved) {
    const node = boxes.get(box.id);
    if (!unlocked(node)) continue;
    const bounds = node.getStage()
      ? diagramAnnotationBoundsOnSheet(sheet, annotation, mainLayer)
      : undefined;
    if (!bounds) continue;
    node.setAttrs({ ...bounds, scaleX: 1, scaleY: 1, rotation: 0 });
    recordAnnotationBox(node, annotation);
    touched.add(node);
  }

  const suppressed = getSuppressedDiagramAnnotationIdsForFile(blueprint, sheetId, ornate.stage);
  const ids = canvasNodeIds(mainLayer);
  const rects = diff.added.flatMap((annotation) => {
    if (isDiagramAnnotationSuppressed(suppressed, annotation.id, sheetId)) return [];
    if (diagramRectIdCandidates(annotation.id, sheetId).some((id) => ids.has(id))) return [];
    const bounds = diagramAnnotationBoundsOnSheet(sheet, annotation, mainLayer);
    if (!bounds) return [];
    const rect = createDiagramAnnotationRect({
      annotation,
      shapeId: `${annotation.id}-shape-${sheetId}`,
      fileId: sheetId,
      pageNumber: annotationPage(annotation),
      bounds,
      stage: ornate.stage,
    });
    recordAnnotation(rect.shape, annotation);
    return [rect];
  });
  if (rects.length > 0) {
    ornate.addShape(rects);
    for (const rect of rects) ornate.moveOverlayToBandTop(rect.shape);
    // Like hydration: time series shapes on the sheet stay above its annotation boxes.
    ornate.moveTimeseriesLinkedDrawingShapesToTop(sheetId);
  }
  const added = rects.map((rect) => rect.shape);

  return {
    updateShapeRuleGroups: (current) => {
      const groups: ShapeRuleGroups = { ...(current.shapeRuleGroups ?? {}) };
      for (const key of removedKeys) delete groups[key];
      Object.assign(
        groups,
        inheritedAnnotationRuleGroups({ ...current, shapeRuleGroups: groups }, sheetId, added)
      );
      for (const change of linkChanges) {
        const next = swapAssetRuleGroups(
          current,
          groups[change.shapeKey],
          change.before,
          change.after
        );
        if (next.length > 0) groups[change.shapeKey] = next;
        else delete groups[change.shapeKey];
      }
      return groups;
    },
    touchedKeys: [...added, ...touched].map(konvaNodeRuleKey),
    removedKeys,
    linkChanges,
    ...(lockedBoxes.size > 0 ? { skippedLockedBoxes: lockedBoxes.size } : {}),
  };
}
