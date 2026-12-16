import type { PropertyBinding, RuleOutput } from "@/Blueprint/typings";
import { applyRelationFillForCanvas } from "@/Blueprint/utils/canvas-rule-apply";
import {
  extractRelationBadgeConfig,
  filterRelationRuleOutputs,
} from "@/Blueprint/utils/relation-icon-config";
import { konvaNodeRuleKey } from "@/Blueprint/utils/rule-shape-keys";
import Konva from "konva";

export type RelationBadgeGroupIndex = Map<string, Konva.Group>;

export type RelationBadgeClickTarget = {
  bounds: { x: number; y: number; width: number; height: number };
  relationView: { space: string; externalId: string; version: string };
  linkProperty: string;
};

export type RelationBadgeClickMeta = {
  group: Konva.Group;
  assetSpace: string;
  assetExternalId: string;
  assetName?: string;
  targets: RelationBadgeClickTarget[];
};

export type RelationBadgeClickMetaIndex = Map<string, RelationBadgeClickMeta>;

function pointerInBounds(
  pointer: { x: number; y: number },
  rect: { x: number; y: number; width: number; height: number }
): boolean {
  return (
    pointer.x >= rect.x &&
    pointer.x <= rect.x + rect.width &&
    pointer.y >= rect.y &&
    pointer.y <= rect.y + rect.height
  );
}

/**
 * Transform a stage-space pointer into the local coordinate space of a badge
 * group's parent. Bounds are stored in parent-local coords so they stay valid
 * across pan/zoom — we transform the pointer instead.
 */
function pointerInParentSpace(
  pointer: { x: number; y: number },
  group: Konva.Group
): { x: number; y: number } | null {
  const parent = group.getParent();
  if (!parent) return null;
  return parent.getAbsoluteTransform().copy().invert().point(pointer);
}

/** Canvas-level hit test — badges use `listening: false` so Konva does not propagate events. */
export function hitTestRelationBadgeClick(
  stage: Konva.Stage,
  clickMetaIndex: RelationBadgeClickMetaIndex
): { meta: RelationBadgeClickMeta; target: RelationBadgeClickTarget } | null {
  const pointer = stage.getPointerPosition();
  if (!pointer) return null;

  let best: {
    meta: RelationBadgeClickMeta;
    target: RelationBadgeClickTarget;
    z: number;
  } | null = null;

  for (const meta of clickMetaIndex.values()) {
    if (!meta.assetExternalId) continue;
    const localPointer = pointerInParentSpace(pointer, meta.group);
    if (!localPointer) continue;
    const groupZ = meta.group.getZIndex();
    for (const target of meta.targets) {
      if (!target.relationView) continue;
      if (!pointerInBounds(localPointer, target.bounds)) continue;
      if (!best || groupZ >= best.z) {
        best = { meta, target, z: groupZ };
      }
    }
  }

  return best ? { meta: best.meta, target: best.target } : null;
}

export function isPointerOverRelationBadge(
  stage: Konva.Stage,
  clickMetaIndex: RelationBadgeClickMetaIndex
): boolean {
  const pointer = stage.getPointerPosition();
  if (!pointer) return false;
  for (const meta of clickMetaIndex.values()) {
    const localPointer = pointerInParentSpace(pointer, meta.group);
    if (!localPointer) continue;
    for (const target of meta.targets) {
      if (pointerInBounds(localPointer, target.bounds)) return true;
    }
  }
  return false;
}

/** Apply or clear relation rule fill on a Konva drawing node (overlay path — instant on toggle). */
export function applyRelationFillToKonvaNode(node: Konva.Node, fill: string | undefined): void {
  const original = node.attrs._originalAttrs as
    | { fill?: string; stroke?: string; strokeWidth?: number }
    | undefined;

  if (!fill) {
    if (original) {
      node.setAttrs({
        fill: original.fill,
        stroke: original.stroke,
        strokeWidth: original.strokeWidth,
      });
      node.getLayer()?.batchDraw();
    }
    return;
  }

  if (!original) {
    node.attrs._originalAttrs = {
      fill: node.attrs.fill,
      stroke: node.attrs.stroke,
      strokeWidth: node.attrs.strokeWidth,
    };
  }

  let konvaFill = fill;
  try {
    konvaFill = applyRelationFillForCanvas(fill) ?? fill;
  } catch {
    /* keep raw fill */
  }
  node.setAttrs({ fill: konvaFill });
  node.getLayer()?.batchDraw();
}

function resolveDrawingShapeKey(shape: Konva.Node, fallbackKey: string): string {
  const rawId = shape.id();
  if (rawId?.startsWith("rbadge_")) {
    return rawId.slice("rbadge_".length);
  }
  return konvaNodeRuleKey(shape) || fallbackKey;
}

function badgeGroupChildren(badgeGroup: Konva.Container): Konva.Node[] {
  const children = badgeGroup.getChildren();
  return Array.isArray(children) ? children : [];
}

export function isLiveRelationBadgeGroup(node: Konva.Node | undefined | null): node is Konva.Group {
  if (!node || node.getClassName() !== "Group") return false;
  return badgeGroupChildren(node as Konva.Group).length > 0;
}

function relationBadgeGroupId(drawId: string): string {
  return `rbadge_${drawId}`;
}

/** True when a live badge group exists in the index or as a sibling under the shape parent. */
export function relationBadgeLiveForDrawId(
  drawId: string,
  badgeGroupIndex: RelationBadgeGroupIndex,
  parent?: Konva.Container | null
): boolean {
  if (findRelationBadgeGroup(drawId, badgeGroupIndex)) return true;
  if (!parent || typeof parent.getChildren !== "function") return false;
  const badgeGroupId = relationBadgeGroupId(drawId);
  for (const child of parent.getChildren()) {
    if (child.id() === badgeGroupId && isLiveRelationBadgeGroup(child)) return true;
  }
  return false;
}

function relationBadgeGroupCachePixelRatio(): number {
  const dpr =
    typeof window !== "undefined" && window.devicePixelRatio ? window.devicePixelRatio : 1;
  return Math.min(dpr, 2);
}

/** Rasterize badge subtree for GPU-efficient pan redraws (Phase I). */
function cacheRelationBadgeGroup(badgeGroup: Konva.Group): void {
  try {
    badgeGroup.cache({ pixelRatio: relationBadgeGroupCachePixelRatio() });
  } catch {
    // Group may not have valid geometry yet (shadow bounds calculation).
    // Skip caching — badges still render correctly, just without the bitmap optimization.
  }
}

function clearRelationBadgeGroupCache(badgeGroup: Konva.Group): void {
  if (badgeGroup.isCached()) {
    badgeGroup.clearCache();
  }
}

/** O(siblings) fallback when index misses — used by shape-delete path outside the overlay. */
function destroyBadgeGroupInParent(
  drawId: string,
  parent: Konva.Container | null | undefined,
  badgeGroupIndex: RelationBadgeGroupIndex
): void {
  if (!parent || typeof parent.getChildren !== "function") return;
  const badgeGroupId = relationBadgeGroupId(drawId);
  for (const child of parent.getChildren()) {
    if (child.id() !== badgeGroupId) continue;
    if (child.getClassName() === "Group") {
      clearRelationBadgeGroupCache(child as Konva.Group);
    }
    child.destroy();
    badgeGroupIndex.delete(drawId);
  }
}

function destroyRelationBadgeGroup(
  drawId: string,
  badgeGroupIndex: RelationBadgeGroupIndex,
  parent?: Konva.Container | null,
  badgeClickMetaIndex?: RelationBadgeClickMetaIndex
): void {
  const indexed = badgeGroupIndex.get(drawId);
  if (indexed) {
    clearRelationBadgeGroupCache(indexed);
    indexed.destroy();
    badgeGroupIndex.delete(drawId);
    badgeClickMetaIndex?.delete(drawId);
    return;
  }
  destroyBadgeGroupInParent(drawId, parent, badgeGroupIndex);
  badgeClickMetaIndex?.delete(drawId);
}

/** Remove relation badge overlay(s) for a canvas shape being deleted. */
export function destroyRelationBadgeForShapeNode(
  stage: Konva.Stage | undefined,
  shape: Konva.Node,
  shapeKey?: string,
  badgeGroupIndex?: RelationBadgeGroupIndex
): void {
  if (!stage) return;
  const drawId = shapeKey ?? resolveDrawingShapeKey(shape, konvaNodeRuleKey(shape));
  const index = badgeGroupIndex ?? new Map<string, Konva.Group>();
  destroyRelationBadgeGroup(drawId, index, shape.getParent());
}

/**
 * Remove the relation badges of many shapes at once (bulk delete). Each parent's children are
 * indexed by id once; looking each badge up by scanning the parent made a 5k-shape delete
 * quadratic and froze the browser.
 */
export function destroyRelationBadgesForShapeNodes(
  stage: Konva.Stage | undefined,
  shapes: readonly Konva.Node[],
  keysOf: (shape: Konva.Node) => Iterable<string>
): void {
  if (!stage) return;
  const byParent = new Map<Konva.Container, Map<string, Konva.Node[]>>();
  const childrenById = (parent: Konva.Container): Map<string, Konva.Node[]> => {
    let index = byParent.get(parent);
    if (index) return index;
    index = new Map();
    for (const child of parent.getChildren()) {
      const id = child.id();
      if (!id) continue;
      const list = index.get(id);
      if (list) list.push(child);
      else index.set(id, [child]);
    }
    byParent.set(parent, index);
    return index;
  };
  for (const shape of shapes) {
    const parent = shape.getParent();
    if (!parent || typeof parent.getChildren !== "function") continue;
    const index = childrenById(parent);
    const seen = new Set<string>();
    for (const key of keysOf(shape)) {
      if (!key || seen.has(key)) continue;
      seen.add(key);
      const badgeId = relationBadgeGroupId(key);
      for (const badge of index.get(badgeId) ?? []) {
        if (badge.getClassName() === "Group") clearRelationBadgeGroupCache(badge as Konva.Group);
        badge.destroy();
      }
      index.delete(badgeId);
    }
  }
}

/** Move an existing badge group to follow the shape — used during FILE_URL drag without rebuild. */
export function repositionRelationBadgeGroup(
  shape: Konva.Node,
  badgeGroup: Konva.Group,
  options?: { deferBatchDraw?: boolean; badgeClickMetaIndex?: RelationBadgeClickMetaIndex }
): void {
  const parent = shape.getParent();
  if (!parent || !isLiveRelationBadgeGroup(badgeGroup)) return;

  const children = badgeGroupChildren(badgeGroup);
  const shapeRect = shape.getClientRect({ relativeTo: parent, skipShadow: true });
  const badgeWidth = 50;
  const badgeHeight = 28;
  const pointerHeight = 6;
  const badgeGap = 8;
  const badgePadding = 4;

  const badgeRects = children.filter((c) => c.getClassName() === "Rect") as Konva.Rect[];
  const drawId = badgeGroup.id().replace(/^rbadge_/, "");
  const clickMeta = options?.badgeClickMetaIndex?.get(drawId);

  badgeRects.forEach((badge, idx) => {
    const pos = {
      x: shapeRect.x + shapeRect.width - badgeWidth / 2 - idx * (badgeWidth + badgeGap),
      y: shapeRect.y - badgeHeight - pointerHeight - 4,
    };
    badge.x(pos.x - badgeWidth / 2);
    badge.y(pos.y);

    const badgeIndex = children.indexOf(badge);
    const pointer = children[badgeIndex + 1];
    const iconLabel = children[badgeIndex + 2];
    const countLabel = children[badgeIndex + 3];

    if (pointer?.getClassName() === "Line") {
      (pointer as Konva.Line).points([
        pos.x - 6,
        pos.y + badgeHeight,
        pos.x,
        pos.y + badgeHeight + pointerHeight,
        pos.x + 6,
        pos.y + badgeHeight,
      ]);
    }
    if (iconLabel?.getClassName() === "Text") {
      iconLabel.x(pos.x - badgeWidth / 2 + badgePadding);
      iconLabel.y(pos.y);
    }
    if (countLabel?.getClassName() === "Text") {
      countLabel.x(pos.x - badgeWidth / 2 + 18 + badgePadding);
      countLabel.y(pos.y);
    }
  });

  clearRelationBadgeGroupCache(badgeGroup);

  if (clickMeta) {
    badgeRects.forEach((_, idx) => {
      if (clickMeta.targets[idx]) {
        const pos = {
          x: shapeRect.x + shapeRect.width - badgeWidth / 2 - idx * (badgeWidth + badgeGap),
          y: shapeRect.y - badgeHeight - pointerHeight - 4,
        };
        clickMeta.targets[idx].bounds = {
          x: pos.x - badgeWidth / 2,
          y: pos.y,
          width: badgeWidth,
          height: badgeHeight,
        };
      }
    });
  }

  if (!options?.deferBatchDraw) {
    cacheRelationBadgeGroup(badgeGroup);
    parent.getLayer()?.batchDraw();
  }
}

export function findRelationBadgeGroup(
  drawId: string,
  badgeGroupIndex: RelationBadgeGroupIndex
): Konva.Group | undefined {
  const group = badgeGroupIndex.get(drawId);
  if (!group) return undefined;
  if (!isLiveRelationBadgeGroup(group)) {
    badgeGroupIndex.delete(drawId);
    return undefined;
  }
  return group;
}

/**
 * Render or update relation icon badges on a shape.
 * Icons are rendered as separate Konva nodes grouped under a badge container.
 */
export function renderRelationBadges(
  shape: Konva.Node,
  shapeKey: string,
  outputs: RuleOutput[] | undefined,
  stage: Konva.Stage | undefined,
  propertyBindingsByGroupId: Map<string, PropertyBinding[]>,
  badgeGroupIndex: RelationBadgeGroupIndex,
  badgeClickMetaIndex: RelationBadgeClickMetaIndex,
  options?: { forceClear?: boolean; deferBatchDraw?: boolean }
): void {
  if (!stage) return;
  if (shape.id()?.startsWith("rbadge_")) return;

  const drawId = resolveDrawingShapeKey(shape, shapeKey);
  const parent = shape.getParent();

  if (!outputs || outputs.length === 0) {
    // Transient empty eval/cache passes during drag — keep existing badges visible.
    const existing = findRelationBadgeGroup(drawId, badgeGroupIndex);
    if (!options?.forceClear && existing) {
      return;
    }
    destroyRelationBadgeGroup(drawId, badgeGroupIndex, parent, badgeClickMetaIndex);
    return;
  }

  const relationOutputs = filterRelationRuleOutputs(outputs, propertyBindingsByGroupId);
  if (relationOutputs.length === 0) {
    if (!options?.forceClear && findRelationBadgeGroup(drawId, badgeGroupIndex)) return;
    destroyRelationBadgeGroup(drawId, badgeGroupIndex, parent, badgeClickMetaIndex);
    return;
  }

  destroyRelationBadgeGroup(drawId, badgeGroupIndex, parent, badgeClickMetaIndex);
  if (!parent) return;

  const badgeGroup = new Konva.Group({
    id: `rbadge_${drawId}`,
    name: "relation-badge-group",
    listening: false,
    preventSerialize: true,
  });
  parent.add(badgeGroup);
  badgeGroupIndex.set(drawId, badgeGroup);

  const clickTargets: RelationBadgeClickTarget[] = [];
  const assetExternalId = shape.attrs.coreAssetExternalId as string | undefined;
  const assetSpace = (shape.attrs.coreAssetSpace as string) ?? "";
  const assetName = shape.attrs.coreAssetName as string | undefined;

  const shapeRect = shape.getClientRect({ relativeTo: parent, skipShadow: true });

  const ICON_GLYPH: Record<string, string> = {
    briefcase: "⚒",
    bell: "✉",
    flag: "⚐",
    warning: "⚠",
  };

  const badgeWidth = 50;
  const badgeHeight = 28;
  const pointerHeight = 6;
  const badgePadding = 4;
  const badgeGap = 8;
  const cornerRadius = 5;

  const positions = relationOutputs.map((_, idx) => ({
    x: shapeRect.x + shapeRect.width - badgeWidth / 2 - idx * (badgeWidth + badgeGap),
    y: shapeRect.y - badgeHeight - pointerHeight - 4,
  }));

  relationOutputs.forEach((rel, idx) => {
    const config = extractRelationBadgeConfig(rel.output, [rel.binding]);
    if (!config) return;

    const pos = positions[idx];
    const glyph = ICON_GLYPH[config.icon] ?? ICON_GLYPH.flag;
    const countStr =
      config.icon === "warning"
        ? "!"
        : config.showCount && config.count !== undefined
          ? String(config.count)
          : "";

    const badgeFill =
      applyRelationFillForCanvas(config.fill || "#94a3b8") ?? config.fill ?? "#94a3b8";

    // Main badge rect
    const badge = new Konva.Rect({
      x: pos.x - badgeWidth / 2,
      y: pos.y,
      width: badgeWidth,
      height: badgeHeight,
      fill: badgeFill,
      stroke: "white",
      strokeWidth: 1.5,
      cornerRadius,
      shadowColor: "black",
      shadowBlur: 4,
      shadowOffset: { x: 1, y: 2 },
      shadowOpacity: 0.35,
    });

    // Speech bubble pointer (triangle pointing down to shape)
    const pointer = new Konva.Line({
      points: [
        pos.x - 6,
        pos.y + badgeHeight, // left point
        pos.x,
        pos.y + badgeHeight + pointerHeight, // bottom point
        pos.x + 6,
        pos.y + badgeHeight, // right point
      ],
      fill: badgeFill,
      stroke: "white",
      strokeWidth: 1.5,
      closed: true,
      shadowColor: "black",
      shadowBlur: 4,
      shadowOffset: { x: 1, y: 2 },
      shadowOpacity: 0.35,
    });

    // Icon on left (18px width)
    const iconLabel = new Konva.Text({
      x: pos.x - badgeWidth / 2 + badgePadding,
      y: pos.y,
      width: 18,
      height: badgeHeight,
      text: glyph,
      fontSize: 18,
      fontFamily: "Arial, sans-serif",
      fill: "white",
      align: "center",
      verticalAlign: "middle",
    });

    // Count on right (remaining width)
    const countLabel = new Konva.Text({
      x: pos.x - badgeWidth / 2 + 18 + badgePadding,
      y: pos.y,
      width: badgeWidth - 18 - badgePadding * 2,
      height: badgeHeight,
      text: countStr,
      fontSize: 12,
      fontFamily: "Arial, sans-serif",
      fontStyle: "bold",
      fill: "white",
      align: "center",
      verticalAlign: "middle",
    });

    badgeGroup.add(badge);
    badgeGroup.add(pointer);
    badgeGroup.add(iconLabel);
    if (countStr) badgeGroup.add(countLabel);

    if (rel.binding?.relationView && assetExternalId) {
      clickTargets.push({
        bounds: {
          x: pos.x - badgeWidth / 2,
          y: pos.y,
          width: badgeWidth,
          height: badgeHeight,
        },
        relationView: rel.binding.relationView,
        linkProperty: rel.binding.relationLinkProperty || "",
      });
    }
  });

  if (assetExternalId && clickTargets.length > 0) {
    badgeClickMetaIndex.set(drawId, {
      group: badgeGroup,
      assetSpace,
      assetExternalId,
      assetName,
      targets: clickTargets,
    });
  } else {
    badgeClickMetaIndex.delete(drawId);
  }

  if (!options?.deferBatchDraw) {
    cacheRelationBadgeGroup(badgeGroup);
    parent.getLayer()?.batchDraw();
  }
}

/**
 * Cache all uncached badge groups in one pass — called once after the full
 * paint pass completes, not per-badge during chunked paint. Avoids GPU memory
 * pressure from rapid alloc/free cycles during the paint loop.
 */
export function cacheAllBadgeGroups(badgeGroupIndex: RelationBadgeGroupIndex): void {
  for (const group of badgeGroupIndex.values()) {
    if (!group.isCached() && isLiveRelationBadgeGroup(group)) {
      cacheRelationBadgeGroup(group);
    }
  }
}

/** Destroy every live relation badge group on the stage (toggle-off / session reset). */
export function destroyAllRelationBadgeGroupsOnStage(
  stage: Konva.Stage,
  badgeGroupIndex?: RelationBadgeGroupIndex,
  badgeClickMetaIndex?: RelationBadgeClickMetaIndex
): boolean {
  let cleared = false;
  const groupsToDestroy: Konva.Group[] = [];
  stage.find("Group").forEach((node) => {
    const id = node.id();
    if (typeof id !== "string" || !id.startsWith("rbadge_")) return;
    if (!isLiveRelationBadgeGroup(node)) return;
    groupsToDestroy.push(node as Konva.Group);
  });

  for (const group of groupsToDestroy) {
    const drawId = group.id().slice("rbadge_".length);
    if (badgeGroupIndex?.has(drawId)) {
      destroyRelationBadgeGroup(drawId, badgeGroupIndex, group.getParent(), badgeClickMetaIndex);
    } else {
      clearRelationBadgeGroupCache(group);
      group.destroy();
      badgeGroupIndex?.delete(drawId);
      badgeClickMetaIndex?.delete(drawId);
    }
    cleared = true;
  }

  return cleared;
}
