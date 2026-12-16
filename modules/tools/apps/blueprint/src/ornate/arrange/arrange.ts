import Konva from "konva";

import { LOCKED_REASON, type NodeIndex, buildNodeIndex, isNodeFrozen } from "../lock/frozen";
import type { CogniteOrnate } from "../ornate";
import { setZIndexClamped } from "../utils/z-index";

import {
  applyFullOrder,
  applySerializableOrder,
  isSerializable,
  serializableChildren,
} from "./stack-utils";
import { hasStampedZOrder, stampZOrderForArrange } from "./z-order";

export { applyFullOrder, applySerializableOrder, isSerializable, serializableChildren };

/**
 * Stacking model (see the canvas undo/arrange plan).
 *
 * The draw order of a container (normally `layers.main`) is its serializable children, bottom to
 * top. A **unit** is a document (FILE_URL) together with everything attached to it - overlays whose
 * host is `parentFileId` (else `parentAssetShapeId`) and the tool wrapper group that shares the
 * document's id - or a standalone shape.
 *
 * - Units are gathered only while arranging that unit; nothing is regrouped otherwise, so existing
 *   (legacy) blueprints keep exactly their current order.
 * - Forward / backward step past the next *overlapping* unit. Front / back go to the top / bottom
 *   of the scope.
 * - An overlay is arranged inside its own band (the other overlays of its document) and never
 *   below its document.
 * - Decorations (rule tint, TS value text) always sit directly above their host.
 */

export type ArrangeOp = "forward" | "backward" | "front" | "back";

export const ARRANGE_LABELS: Record<ArrangeOp, string> = {
  forward: "Bring forward",
  backward: "Send backward",
  front: "Bring to front",
  back: "Send to back",
};

export type ArrangeAvailability = { enabled: true } | { enabled: false; reason: string };

const REASONS: Record<ArrangeOp, string> = {
  forward: "Nothing overlapping in front",
  backward: "Nothing overlapping behind",
  front: "Already at the front",
  back: "Already at the back",
};

/** Client rect of a node in `container` space. Documents without pixels fall back to attrs. */
export function nodeBounds(
  node: Konva.Node,
  container: Konva.Container
): { x: number; y: number; width: number; height: number } {
  const rect = node.getClientRect({
    relativeTo: container,
    skipShadow: true,
    skipStroke: true,
  });
  if (rect.width > 0 || rect.height > 0) return rect;
  const w = Number(node.attrs.width) || 0;
  const h = Number(node.attrs.height) || 0;
  const sx = node.scaleX?.() ?? 1;
  const sy = node.scaleY?.() ?? 1;
  return { x: node.x(), y: node.y(), width: w * sx, height: h * sy };
}

const intersects = (
  a: { x: number; y: number; width: number; height: number },
  b: { x: number; y: number; width: number; height: number }
) => a.x < b.x + b.width && a.x + a.width > b.x && a.y < b.y + b.height && a.y + a.height > b.y;

const isDocument = (node: Konva.Node) => node.attrs.type === "FILE_URL";

type Unit = {
  root: Konva.Node;
  /** Members in stack order (bottom to top). */
  members: Konva.Node[];
};

type Scope = {
  container: Konva.Container;
  children: Konva.Node[];
  indexOf: Map<Konva.Node, number>;
  rootOf: (node: Konva.Node) => Konva.Node;
  units: Map<Konva.Node, Unit>;
};

function buildScope(container: Konva.Container): Scope {
  const children = serializableChildren(container);
  const indexOf = new Map(children.map((c, i) => [c, i] as const));
  const byId = new Map<string, Konva.Node[]>();
  for (const c of children) {
    const id = c.id();
    if (!id) continue;
    const list = byId.get(id);
    if (list) list.push(c);
    else byId.set(id, [c]);
  }

  const hostOf = (node: Konva.Node): Konva.Node | undefined => {
    // A tool wrapper group shares its document's id.
    if (node.attrs.type === "GROUP") {
      const doc = byId.get(node.id())?.find((c) => c !== node && isDocument(c));
      if (doc) return doc;
    }
    for (const attr of ["parentFileId", "parentAssetShapeId"] as const) {
      const hostId = node.attrs[attr];
      if (hostId === undefined || hostId === null || hostId === "") continue;
      const hosts = byId.get(String(hostId))?.filter((c) => c !== node);
      if (hosts && hosts.length > 0) return hosts.find(isDocument) ?? hosts[0];
    }
    return undefined;
  };

  const rootCache = new Map<Konva.Node, Konva.Node>();
  const rootOf = (node: Konva.Node): Konva.Node => {
    const cached = rootCache.get(node);
    if (cached) return cached;
    let cur = node;
    for (let depth = 0; depth < 6; depth++) {
      const host = hostOf(cur);
      if (!host || host === cur) break;
      cur = host;
    }
    rootCache.set(node, cur);
    return cur;
  };

  const units = new Map<Konva.Node, Unit>();
  for (const c of children) {
    const root = rootOf(c);
    const unit = units.get(root);
    if (unit) unit.members.push(c);
    else units.set(root, { root, members: [c] });
  }
  return { container, children, indexOf, rootOf, units };
}

function unitBounds(u: Unit, s: Scope) {
  let minX = Number.POSITIVE_INFINITY;
  let minY = Number.POSITIVE_INFINITY;
  let maxX = Number.NEGATIVE_INFINITY;
  let maxY = Number.NEGATIVE_INFINITY;
  for (const m of u.members) {
    const b = nodeBounds(m, s.container);
    minX = Math.min(minX, b.x);
    minY = Math.min(minY, b.y);
    maxX = Math.max(maxX, b.x + b.width);
    maxY = Math.max(maxY, b.y + b.height);
  }
  return { x: minX, y: minY, width: maxX - minX, height: maxY - minY };
}

/** Move `movers` (keeping their relative order) next to `anchor` or to an end of `list`. */
function placeBlock(
  list: Konva.Node[],
  movers: Set<Konva.Node>,
  place: { kind: "top" } | { kind: "bottom" } | { kind: "above" | "below"; anchor: Konva.Node }
): Konva.Node[] {
  const moving = list.filter((n) => movers.has(n));
  const rest = list.filter((n) => !movers.has(n));
  let at: number;
  if (place.kind === "top") at = rest.length;
  else if (place.kind === "bottom") at = 0;
  else {
    const i = rest.indexOf(place.anchor);
    if (i < 0) return list;
    at = place.kind === "above" ? i + 1 : i;
  }
  return [...rest.slice(0, at), ...moving, ...rest.slice(at)];
}

const sameOrder = (a: Konva.Node[], b: Konva.Node[]) =>
  a.length === b.length && a.every((n, i) => n === b[i]);

/**
 * Compute the new stack order of `scope` after applying `op` to `selected` (nodes already filtered
 * to the movable ones in this scope). Pure: does not touch Konva.
 */
function computeOrder(scope: Scope, selected: Konva.Node[], op: ArrangeOp): Konva.Node[] {
  let list = [...scope.children];
  // Split into overlays (arranged inside their band) and top-level units. An overlay whose
  // document is also selected simply travels with that unit.
  const tops = selected.filter((n) => scope.rootOf(n) === n);
  const selectedRoots = new Set(tops);
  const overlays = selected.filter(
    (n) => scope.rootOf(n) !== n && !selectedRoots.has(scope.rootOf(n))
  );

  // --- Overlays: inside their band, never below their document. ---
  if (overlays.length > 0) {
    const byRoot = new Map<Konva.Node, Konva.Node[]>();
    for (const n of overlays) {
      const root = scope.rootOf(n);
      byRoot.set(root, [...(byRoot.get(root) ?? []), n]);
    }
    for (const [root, movingNodes] of byRoot) {
      const moving = new Set(movingNodes);
      const band = (scope.units.get(root)?.members ?? []).filter((m) => m !== root);
      list = arrangeInBand(scope, list, band, moving, op);
    }
  }

  // --- Top-level units (documents and standalone shapes). ---
  if (tops.length > 0) {
    const ordered = [...tops].sort(
      (a, b) => (scope.indexOf.get(a) ?? 0) - (scope.indexOf.get(b) ?? 0)
    );
    const unitsSelected = ordered
      .map((n) => scope.units.get(n))
      .filter((u): u is Unit => u !== undefined);
    list = arrangeUnits(scope, list, unitsSelected, selectedRoots, op);
  }
  return list;
}

function indexIn(list: Konva.Node[]) {
  return new Map(list.map((n, i) => [n, i] as const));
}

function arrangeInBand(
  scope: Scope,
  list: Konva.Node[],
  band: Konva.Node[],
  moving: Set<Konva.Node>,
  op: ArrangeOp
): Konva.Node[] {
  const others = band.filter((m) => !moving.has(m));
  const sortedMoving = band.filter((m) => moving.has(m));
  if (others.length === 0 || sortedMoving.length === 0) return list;

  if (op === "front") {
    const idx = indexIn(list);
    const top = others.reduce((a, b) => ((idx.get(a) ?? 0) > (idx.get(b) ?? 0) ? a : b));
    return placeBlock(list, moving, { kind: "above", anchor: top });
  }
  if (op === "back") {
    const idx = indexIn(list);
    const bottom = others.reduce((a, b) => ((idx.get(a) ?? 0) < (idx.get(b) ?? 0) ? a : b));
    return placeBlock(list, moving, { kind: "below", anchor: bottom });
  }

  // Step one overlapping band member, processing from the leading edge so a pack stays together.
  const ordered = op === "forward" ? [...sortedMoving].reverse() : sortedMoving;
  let next = list;
  for (const node of ordered) {
    const idx = indexIn(next);
    const at = idx.get(node) ?? 0;
    const bounds = nodeBounds(node, scope.container);
    const candidates = others
      .filter((o) => (op === "forward" ? (idx.get(o) ?? 0) > at : (idx.get(o) ?? 0) < at))
      .filter((o) => intersects(bounds, nodeBounds(o, scope.container)))
      .sort((a, b) => ((idx.get(a) ?? 0) - (idx.get(b) ?? 0)) * (op === "forward" ? 1 : -1));
    const target = candidates[0];
    if (!target) continue;
    next = placeBlock(next, new Set([node]), {
      kind: op === "forward" ? "above" : "below",
      anchor: target,
    });
  }
  return next;
}

function arrangeUnits(
  scope: Scope,
  list: Konva.Node[],
  selectedUnits: Unit[],
  selectedRoots: Set<Konva.Node>,
  op: ArrangeOp
): Konva.Node[] {
  const movers = new Set(selectedUnits.flatMap((u) => u.members));
  if (op === "front") return placeBlock(list, movers, { kind: "top" });
  if (op === "back") return placeBlock(list, movers, { kind: "bottom" });

  const otherUnits = [...scope.units.values()].filter((u) => !selectedRoots.has(u.root));
  const ordered = op === "forward" ? [...selectedUnits].reverse() : selectedUnits;
  let next = list;
  for (const unit of ordered) {
    const idx = indexIn(next);
    const top = Math.max(...unit.members.map((m) => idx.get(m) ?? 0));
    const bottom = Math.min(...unit.members.map((m) => idx.get(m) ?? 0));
    const bounds = unitBounds(unit, scope);
    const candidates = otherUnits
      .map((u) => ({
        u,
        top: Math.max(...u.members.map((m) => idx.get(m) ?? 0)),
        bottom: Math.min(...u.members.map((m) => idx.get(m) ?? 0)),
      }))
      .filter((c) => (op === "forward" ? c.top > top : c.bottom < bottom))
      .filter((c) => intersects(bounds, unitBounds(c.u, scope)));
    if (candidates.length === 0) continue;
    if (op === "forward") {
      candidates.sort((a, b) => a.top - b.top);
      const anchor = next[candidates[0].top];
      next = placeBlock(next, new Set(unit.members), { kind: "above", anchor });
    } else {
      candidates.sort((a, b) => b.bottom - a.bottom);
      const anchor = next[candidates[0].bottom];
      next = placeBlock(next, new Set(unit.members), { kind: "below", anchor });
    }
  }
  return next;
}

/**
 * Re-sync decorations: non-serialized nodes with `decorationOf` (host id) sit directly above their
 * host, ordered by `decorationRank` (rule tint 0, TS value text 1).
 */
export function syncDecorations(container: Konva.Container): void {
  const children = [...container.getChildren()];
  const decorations = children.filter(
    (c) => !isSerializable(c) && c.attrs.decorationOf !== undefined
  );
  if (decorations.length === 0) return;
  const hosts = new Map<string, Konva.Node>();
  for (const c of children) {
    const id = c.id();
    if (id && isSerializable(c) && !hosts.has(id)) hosts.set(id, c);
  }
  const byHost = new Map<Konva.Node, Konva.Node[]>();
  const decorationSet = new Set(decorations);
  for (const d of decorations) {
    const host = hosts.get(String(d.attrs.decorationOf));
    if (!host) continue;
    byHost.set(host, [...(byHost.get(host) ?? []), d]);
  }
  const placed = new Set(Array.from(byHost.values()).flat());
  const next: Konva.Node[] = [];
  for (const c of children) {
    if (placed.has(c) && decorationSet.has(c)) continue;
    next.push(c);
    const decs = byHost.get(c);
    if (decs) {
      next.push(
        ...[...decs].sort((a, b) => (a.attrs.decorationRank ?? 0) - (b.attrs.decorationRank ?? 0))
      );
    }
  }
  applyFullOrder(container, next);
}

/**
 * Destroy the decorations (rule tint, TS value text, ...) of nodes that are about to be removed.
 * Decorations are layer-level siblings of their host, so destroying a host - or a document group
 * that contains it - would otherwise leave them behind. Call before destroying `removed`.
 */
export function destroyDecorationsForHosts(
  ornate: Pick<CogniteOrnate, "stage">,
  removed: readonly Konva.Node[]
): number {
  const stage = ornate.stage;
  if (!stage || removed.length === 0) return 0;
  const hostIds = new Set<string>();
  const addId = (node: Konva.Node) => {
    const id = node.id();
    if (id) hostIds.add(id);
  };
  for (const node of removed) {
    addId(node);
    if (typeof (node as Konva.Container).find === "function") {
      (node as Konva.Container).find((n: Konva.Node) => {
        addId(n);
        return false;
      });
    }
  }
  if (hostIds.size === 0) return 0;
  const removedSet = new Set<Konva.Node>(removed);
  const decorations = stage.find(
    (n: Konva.Node) =>
      !isSerializable(n) &&
      n.attrs.decorationOf !== undefined &&
      hostIds.has(String(n.attrs.decorationOf)) &&
      !removedSet.has(n)
  );
  for (const d of decorations) d.destroy();
  return decorations.length;
}

/**
 * Place a decoration node directly above its host (after the host's lower-ranked decorations).
 * Local O(k) version used by per-node overlay updates; `syncDecorations` does the whole container.
 */
export function placeDecorationAboveHost(decoration: Konva.Node, host: Konva.Node): void {
  const container = decoration.getParent();
  if (!container || host.getParent() !== container) return;
  const children = container.getChildren();
  const rank = decoration.attrs.decorationRank ?? 0;
  const hostId = host.id();
  let target = host.zIndex() + 1;
  while (target < children.length) {
    const c = children[target];
    const isLowerRankDecoration =
      c !== decoration &&
      !isSerializable(c) &&
      c.attrs.decorationOf === hostId &&
      (c.attrs.decorationRank ?? 0) < rank;
    if (!isLowerRankDecoration) break;
    target++;
  }
  const current = decoration.zIndex();
  if (current === target) return;
  setZIndexClamped(decoration, current < target ? target - 1 : target);
}

/**
 * The host itself when it is a child of `layer`, otherwise its ancestor that is (a drawing sits
 * inside its sheet's wrapper group, whose position in the layer decides what covers it).
 */
export function stackingNodeOf(host: Konva.Node, layer: Konva.Layer): Konva.Node {
  let node: Konva.Node = host;
  let parent = node.getParent();
  while (parent && parent !== layer) {
    node = parent;
    parent = node.getParent();
  }
  return node;
}

/** Put every layer-level decoration of `host` (tint, badge) back above the host's stacking node. */
export function restackDecorationsOf(host: Konva.Node, layer: Konva.Layer): void {
  const id = host.id();
  if (!id) return;
  const decorations = layer
    .getChildren((c) => !isSerializable(c) && String(c.attrs.decorationOf) === id)
    .sort((a, b) => (a.attrs.decorationRank ?? 0) - (b.attrs.decorationRank ?? 0));
  const anchor = stackingNodeOf(host, layer);
  for (const decoration of decorations) placeDecorationAboveHost(decoration, anchor);
}

export type ArrangeResult =
  | { changed: true; containers: Konva.Container[]; moved: Konva.Node[] }
  | { changed: false; reason: string };

function groupByContainer(nodes: readonly Konva.Node[]): Map<Konva.Container, Konva.Node[]> {
  const map = new Map<Konva.Container, Konva.Node[]>();
  for (const n of nodes) {
    const parent = n.getParent();
    if (!parent) continue;
    map.set(parent, [...(map.get(parent) ?? []), n]);
  }
  return map;
}

type Plan = {
  container: Konva.Container;
  before: Konva.Node[];
  after: Konva.Node[];
};

function plan(
  nodes: readonly Konva.Node[],
  op: ArrangeOp,
  index: NodeIndex
): { plans: Plan[]; reason: string } {
  const selectable = nodes.filter((n) => isSerializable(n) && !(n instanceof Konva.Layer));
  if (selectable.length === 0) return { plans: [], reason: "Nothing selected" };
  const movable = selectable.filter((n) => !isNodeFrozen(n, index));
  if (movable.length === 0) return { plans: [], reason: LOCKED_REASON };

  const plans: Plan[] = [];
  for (const [container, group] of groupByContainer(movable)) {
    const scope = buildScope(container);
    const after = computeOrder(scope, group, op);
    if (!sameOrder(after, scope.children)) {
      plans.push({ container, before: scope.children, after });
    }
  }
  return { plans, reason: REASONS[op] };
}

/** Single source of truth for whether an arrange item is enabled (menus, headers, shortcuts). */
export function getArrangeAvailability(
  ornate: Pick<CogniteOrnate, "layers">,
  nodes: readonly Konva.Node[],
  op: ArrangeOp
): ArrangeAvailability {
  const { plans, reason } = plan(nodes, op, buildNodeIndex(ornate));
  return plans.length > 0 ? { enabled: true } : { enabled: false, reason };
}

/** Apply `op` to `nodes`. Locked units are never moved. The caller records the history step. */
export function arrangeNodes(
  ornate: Pick<CogniteOrnate, "layers">,
  nodes: readonly Konva.Node[],
  op: ArrangeOp
): ArrangeResult {
  const { plans, reason } = plan(nodes, op, buildNodeIndex(ornate));
  if (plans.length === 0) return { changed: false, reason };
  const moved = new Set<Konva.Node>();
  for (const p of plans) {
    // Persist the new order (first arrange stamps the current order as-is).
    for (const n of stampZOrderForArrange(p.before, p.after)) moved.add(n);
    applySerializableOrder(p.container, p.after);
    syncDecorations(p.container);
    p.after.forEach((n, i) => {
      if (p.before[i] !== n) moved.add(n);
    });
    p.container.getLayer()?.batchDraw();
  }
  return {
    changed: true,
    containers: plans.map((p) => p.container),
    moved: [...moved],
  };
}

/**
 * Overlays (annotation rects, TS boxes) must never sit below their own document. Used after a
 * hydration re-import on blueprints whose order has been arranged (stamped); legacy blueprints
 * keep the original "raise every linked overlay to the top" behaviour in `CogniteOrnate`.
 */
export function raiseOverlaysAboveHosts(container: Konva.Container, parentFileId?: string): void {
  const scope = buildScope(container);
  let list = [...scope.children];
  let changed = false;
  for (const [root, unit] of scope.units) {
    if (!isDocument(root)) continue;
    if (parentFileId !== undefined && String(root.id()) !== String(parentFileId)) continue;
    for (const member of unit.members) {
      if (member === root || member.attrs.type === "GROUP") continue;
      const idx = indexIn(list);
      const rootAt = idx.get(root) ?? 0;
      if ((idx.get(member) ?? 0) > rootAt) continue;
      const above = unit.members
        .filter((m) => m !== member)
        .reduce((a, b) => ((idx.get(a) ?? 0) > (idx.get(b) ?? 0) ? a : b), root);
      list = placeBlock(list, new Set([member]), {
        kind: "above",
        anchor: above,
      });
      changed = true;
    }
  }
  if (!changed || sameOrder(list, scope.children)) return;
  stampZOrderForArrange(scope.children, list);
  applySerializableOrder(container, list);
  syncDecorations(container);
  container.getLayer()?.batchDraw();
}

/**
 * Put a newly created overlay at the top of its host's band. Legacy blueprints (no `zOrder`)
 * keep the old behaviour: top of the whole layer.
 */
export function moveOverlayToBandTop(node: Konva.Node): void {
  const container = node.getParent();
  if (!container || !hasStampedZOrder(container)) {
    node.moveToTop();
    return;
  }
  const scope = buildScope(container);
  const root = scope.rootOf(node);
  if (root === node) {
    node.moveToTop();
    return;
  }
  const unit = scope.units.get(root);
  const members = (unit?.members ?? []).filter((m) => m !== node);
  const anchor = members.reduce(
    (a, b) => ((scope.indexOf.get(a) ?? 0) > (scope.indexOf.get(b) ?? 0) ? a : b),
    root
  );
  const list = placeBlock([...scope.children], new Set([node]), {
    kind: "above",
    anchor,
  });
  if (sameOrder(list, scope.children)) return;
  stampZOrderForArrange(scope.children, list);
  applySerializableOrder(container, list);
  syncDecorations(container);
}
