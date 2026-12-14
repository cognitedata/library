import { destroyRelationBadgesForShapeNodes } from "@/Blueprint/Blueprint/relation-badge-canvas";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import {
  type DiagramAnnotationSuppression,
  applyDiagramAnnotationSuppressionsOnStage,
  canonicalDiagramAnnotationId,
  extractDiagramAnnotationIdFromShapeKey,
  isAnnotationKeyOfDocuments,
  suppressDiagramAnnotationsInExport,
} from "@/Blueprint/utils/annotation-canvas";
import { konvaNodeRuleKey, ruleEvalShapeKeyCandidates } from "@/Blueprint/utils/rule-shape-keys";
import type { CogniteOrnate } from "@/ornate";
import { destroyDecorationsForHosts } from "@/ornate/arrange/arrange";
import { drawingWrapperKey } from "@/ornate/drawing-wrapper";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import { buildNodeIndex, hostAmong, isNodeFrozen, partitionFrozen } from "@/ornate/lock/frozen";
import { markFileUrlForUndo } from "@/ornate/shapes/file-url/file-url";
import { perfSpan } from "@/utils/perf";
import type Konva from "konva";

type AssetRef = { externalId: string; space: string };

function addNodeDeleteKeys(node: Konva.Node, deletedKeys: Set<string>): void {
  for (const key of ruleEvalShapeKeyCandidates(node)) {
    if (key) deletedKeys.add(key);
  }
}

function addAssetRef(node: Konva.Node, assetRefs: AssetRef[]): void {
  const externalId = String(node.attrs?.coreAssetExternalId ?? "").trim();
  if (!externalId) return;
  assetRefs.push({
    externalId,
    space: String(node.attrs?.coreAssetSpace ?? "").trim(),
  });
}

function assetRefMatches(node: Konva.Node, refs: AssetRef[]): boolean {
  const externalId = String(node.attrs?.coreAssetExternalId ?? "").trim();
  if (!externalId) return false;
  const space = String(node.attrs?.coreAssetSpace ?? "").trim();
  return refs.some(
    (ref) => ref.externalId === externalId && (ref.space === space || !ref.space || !space)
  );
}

function collectAnnotationSuppressions(nodes: Konva.Node[]): DiagramAnnotationSuppression[] {
  const suppressions: DiagramAnnotationSuppression[] = [];
  for (const node of nodes) {
    const parentFileId = node.attrs?.parentFileId;
    if (parentFileId == null || !String(parentFileId).trim()) continue;
    const parentId = String(parentFileId);
    const shapeKey = konvaNodeRuleKey(node);
    const annotationId = extractDiagramAnnotationIdFromShapeKey(shapeKey, parentId);
    if (!annotationId) continue;
    suppressions.push({
      parentFileId: parentId,
      annotationId: canonicalDiagramAnnotationId(annotationId, parentId),
    });
  }
  return suppressions;
}

/**
 * The selected nodes plus everything that depends on them: main-layer shapes hosted by a removed
 * document or asset shape, and drawings linked to a removed shape's asset — transitively.
 * Indexes the canvas once, so the cost stays linear in the canvas size.
 */
function collectNodesToDelete(
  nodes: Konva.Node[],
  instance: CogniteOrnate
): { nodesToDestroy: Konva.Node[]; deletedKeys: Set<string> } {
  const stage = instance.stage;
  const mainLayer = instance.layers?.main;
  const toDestroy = new Map<string, Konva.Node>();
  const deletedKeys = new Set<string>();

  const byHost = new Map<string, Konva.Node[]>();
  const addTo = (map: Map<string, Konva.Node[]>, key: string, node: Konva.Node) => {
    const list = map.get(key);
    if (list) list.push(node);
    else map.set(key, [node]);
  };
  for (const child of mainLayer?.getChildren() ?? []) {
    const wrapsFileId = child.attrs?.wrapsFileId;
    if (child.attrs?.type === "GROUP" && wrapsFileId != null && wrapsFileId !== "") {
      addTo(byHost, String(wrapsFileId), child);
    }
    const parentFileId = child.attrs?.parentFileId;
    if (parentFileId != null) addTo(byHost, String(parentFileId), child);
    const parentAssetShapeId = child.attrs?.parentAssetShapeId;
    if (parentAssetShapeId != null) addTo(byHost, String(parentAssetShapeId), child);
  }
  const drawingsByAsset = new Map<string, Konva.Node[]>();
  for (const drawing of stage?.find(".drawing") ?? []) {
    const externalId = String(drawing.attrs?.coreAssetExternalId ?? "").trim();
    if (externalId) addTo(drawingsByAsset, externalId, drawing);
  }

  const queue: { node: Konva.Node; fromAsset: boolean }[] = [];
  const take = (node: Konva.Node, fromAsset: boolean) => {
    const konvaId = String(node.id());
    if (!konvaId || toDestroy.has(konvaId)) return;
    toDestroy.set(konvaId, node);
    queue.push({ node, fromAsset });
  };
  for (const node of nodes) take(node, false);

  // Breadth-first: each newly removed node can pull in its hosted shapes and asset drawings.
  for (let i = 0; i < queue.length; i++) {
    const { node, fromAsset } = queue[i];
    const keysBefore = new Set<string>();
    for (const key of ruleEvalShapeKeyCandidates(node)) {
      if (key && !deletedKeys.has(key)) keysBefore.add(key);
    }
    addNodeDeleteKeys(node, deletedKeys);
    for (const key of keysBefore) {
      for (const hosted of byHost.get(key) ?? []) take(hosted, false);
    }
    // Asset-linked drawings removed with an asset don't extend the asset set themselves.
    if (fromAsset) continue;
    const assetRefs: AssetRef[] = [];
    addAssetRef(node, assetRefs);
    for (const ref of assetRefs) {
      for (const drawing of drawingsByAsset.get(ref.externalId) ?? []) {
        if (assetRefMatches(drawing, assetRefs)) take(drawing, true);
      }
    }
  }

  return { nodesToDestroy: [...toDestroy.values()], deletedKeys };
}

export type LockedDeleteImpact = {
  /** Locked items (other than sheets) that deleting `nodes` would remove: selected or taken along. */
  lockedCount: number;
  /** Sheets among everything that would be removed. */
  sheetCount: number;
  /** Selected sheets that are locked. */
  lockedSheetCount: number;
};

/**
 * What a delete of `nodes` would remove that the user had locked. Selected items that are locked
 * (or frozen by a locked sheet) count, and so do locked items attached to a removed sheet or host:
 * they keep their own lock but still go with it. A locked sheet's own boxes go with it silently.
 */
export function lockedItemsToDelete(
  nodes: Konva.Node[],
  instance: CogniteOrnate
): LockedDeleteImpact {
  const impact: LockedDeleteImpact = { lockedCount: 0, sheetCount: 0, lockedSheetCount: 0 };
  if (nodes.length === 0 || instance.readOnly) return impact;
  const index = buildNodeIndex(instance);
  const selected = new Set(nodes);
  const counted = new Set<Konva.Node>();
  const isLockedItem = (n: Konva.Node) =>
    n.attrs?.locked === true && !n.attrs?.preventSerialize && n.attrs?.type !== "FILE_URL";
  const count = (n: Konva.Node) => {
    if (counted.has(n)) return;
    counted.add(n);
    impact.lockedCount++;
  };
  for (const node of nodes) {
    if (node.attrs?.type === "FILE_URL") {
      if (node.attrs.locked === true) impact.lockedSheetCount++;
    } else if (isNodeFrozen(node, index) && !hostAmong(node, index, selected)) {
      count(node);
    }
  }
  for (const node of collectNodesToDelete(nodes, instance).nodesToDestroy) {
    if (node.attrs?.type === "FILE_URL") impact.sheetCount++;
    if (node.attrs?.wrapsFileId) {
      for (const item of (node as Konva.Group).find(isLockedItem)) count(item);
    } else if (isLockedItem(node)) {
      count(node);
    }
  }
  return impact;
}

export type DeleteShapesResult = {
  /**
   * Serializable nodes removed: the selection plus annotation rects, hosted shapes and linked
   * drawings. It depends on the canvas, not on which of those the user had selected.
   */
  removedCount: number;
  /** Rule/shape keys of everything removed - used to close cards and comment panels. */
  deletedKeys: Set<string>;
  /** Selected nodes that were skipped because they are locked (never with `deleteLocked`). */
  skippedLocked: number;
};

/**
 * THE delete path: the selection button, card headers, the Delete key, Cut and the right-click
 * menu all call this. It skips locked (frozen) shapes unless `deleteLocked` is set (the user
 * accepted "Delete locked items?"), destroys the selected canvas nodes (and dependent annotation
 * shapes), records one undo step and updates blueprint state.
 */
export function deleteSelectedShapes(
  nodes: Konva.Node[],
  instance: CogniteOrnate,
  setBlueprint: (
    updater: (prev: BlueprintDefinition | undefined) => BlueprintDefinition | undefined
  ) => void,
  options?: { historyLabel?: string; deleteLocked?: boolean }
): DeleteShapesResult {
  const empty: DeleteShapesResult = {
    removedCount: 0,
    deletedKeys: new Set(),
    skippedLocked: 0,
  };
  if (nodes.length === 0 || instance.readOnly) return empty;

  const { movable, frozen } = options?.deleteLocked
    ? { movable: [...nodes], frozen: [] }
    : partitionFrozen(nodes, buildNodeIndex(instance));
  if (movable.length === 0) return { ...empty, skippedLocked: frozen.length };

  const endSpan = perfSpan("canvas:delete");
  // Capture external state (rule groups) before it is removed so undo can restore it.
  instance.history.refreshMeta();

  const stage = instance.stage;
  const { nodesToDestroy, deletedKeys } = collectNodesToDelete(movable, instance);

  const removedCount = nodesToDestroy.reduce((count, node) => {
    if (node.attrs?.preventSerialize) return count;
    if (!node.attrs?.wrapsFileId) return count + 1;
    const drawings = (node as Konva.Group).find((n: Konva.Node) => !n.attrs?.preventSerialize);
    return count + drawings.length;
  }, 0);

  destroyRelationBadgesForShapeNodes(stage, nodesToDestroy, ruleEvalShapeKeyCandidates);
  destroyDecorationsForHosts(instance, nodesToDestroy);
  for (const node of nodesToDestroy) {
    const wrapperKey = node.attrs?.wrapsFileId ? drawingWrapperKey(node) : undefined;
    if (wrapperKey && instance.groups?.[wrapperKey] === node) delete instance.groups[wrapperKey];
    markFileUrlForUndo(node);
    node.destroy();
  }
  for (const layer of Object.values(instance.layers ?? {})) layer.batchDraw();

  instance.transformer.setSelectedNodes([]);

  const annotationSuppressions = collectAnnotationSuppressions(nodesToDestroy);
  if (annotationSuppressions.length > 0) {
    applyDiagramAnnotationSuppressionsOnStage(stage, annotationSuppressions);
  }

  const exportedShapes = instance.export();
  const ornateShapes =
    annotationSuppressions.length > 0
      ? suppressDiagramAnnotationsInExport(exportedShapes, annotationSuppressions)
      : exportedShapes;

  instance.emitSaveEvent({ history: options?.historyLabel ?? HISTORY_LABELS.delete });

  const deletedDocumentIds = new Set(
    nodesToDestroy.filter((n) => n.attrs?.type === "FILE_URL").map((n) => String(n.id()))
  );

  setBlueprint((prev) => {
    if (!prev) return prev;
    const nextShapeRuleGroups = { ...(prev.shapeRuleGroups ?? {}) };
    for (const key of deletedKeys) {
      delete nextShapeRuleGroups[key];
    }
    for (const key of Object.keys(nextShapeRuleGroups)) {
      if (isAnnotationKeyOfDocuments(key, deletedDocumentIds)) delete nextShapeRuleGroups[key];
    }
    return {
      ...prev,
      ornateShapes,
      shapeRuleGroups: nextShapeRuleGroups,
    };
  });

  endSpan();
  return { removedCount, deletedKeys, skippedLocked: frozen.length };
}
