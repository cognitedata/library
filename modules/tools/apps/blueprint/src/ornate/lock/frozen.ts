import Konva from "konva";

import type { CogniteOrnate } from "../ornate";

/**
 * Lock = complete freeze of a document *unit*.
 *
 * A node is frozen when it is locked itself, or when it belongs to a locked node: an overlay whose
 * host (`parentFileId`, otherwise `parentAssetShapeId`) is frozen, a drawing inside the tool
 * wrapper group of a frozen document, or anything inside a frozen container. The check is generic
 * on `attrs.locked`, so it also covers other shape types if they become lockable later.
 *
 * This is the single predicate used by drag, resize, nudge, arrange, delete, cut, drawing and the
 * UI's enabled/disabled states.
 */

export const LOCKED_REASON = "Locked — unlock to edit";

/** Fired on the stage for every move, edit or drawing attempt that a lock blocked. */
export const LOCKED_ATTEMPT_EVENT = "lockedAttempt";

export function reportLockedAttempt(ornate: Pick<CogniteOrnate, "stage">, item = false): void {
  if (item) ornate.stage.fire(LOCKED_ATTEMPT_EVENT, { item });
  else ornate.stage.fire(LOCKED_ATTEMPT_EVENT);
}

/** id -> all nodes with that id (a document and its tool wrapper group share an id). */
export type NodeIndex = Map<string, Konva.Node[]>;

export function buildNodeIndex(ornate: Pick<CogniteOrnate, "layers">): NodeIndex {
  const index: NodeIndex = new Map();
  const add = (node: Konva.Node) => {
    const id = node.id() || (node.attrs.id as string | undefined);
    if (!id) return;
    const list = index.get(String(id));
    if (list) list.push(node);
    else index.set(String(id), [node]);
  };
  const walk = (container: Konva.Container, depth: number) => {
    for (const child of container.getChildren()) {
      if (child.attrs.preventSerialize) continue;
      add(child);
      if (child instanceof Konva.Container && child.attrs.type !== "FILE_URL" && depth < 4) {
        walk(child, depth + 1);
      }
    }
  };
  for (const layer of Object.values(ornate.layers)) {
    walk(layer, 0);
  }
  return index;
}

function hostCandidates(node: Konva.Node, index: NodeIndex): Konva.Node[] {
  const out: Konva.Node[] = [];
  const own = String(node.id() || "");
  for (const attr of ["parentAssetShapeId", "parentFileId", "groupId"] as const) {
    const hostId = node.attrs[attr];
    if (hostId === undefined || hostId === null || hostId === "") continue;
    for (const c of index.get(String(hostId)) ?? []) {
      if (c !== node) out.push(c);
    }
  }
  // A tool wrapper group belongs to its document (older saves: the wrapper shares the id).
  const wrapped = node.attrs.type === "GROUP" ? String(node.attrs.wrapsFileId ?? own) : "";
  if (wrapped) {
    for (const c of index.get(wrapped) ?? []) {
      if (c !== node && c.attrs.type === "FILE_URL") out.push(c);
    }
  }
  const parent = node.getParent?.();
  if (parent && !(parent instanceof Konva.Layer) && parent.attrs?.type !== undefined)
    out.push(parent);
  return out;
}

function findHost(
  node: Konva.Node,
  index: NodeIndex,
  matches: (node: Konva.Node) => boolean,
  seen: Set<Konva.Node> = new Set()
): Konva.Node | undefined {
  if (seen.has(node)) return;
  seen.add(node);
  if (matches(node)) return node;
  for (const host of hostCandidates(node, index)) {
    const found = findHost(host, index, matches, seen);
    if (found) return found;
  }
}

export function attachmentSheet(node: Konva.Node, index: NodeIndex) {
  return findHost(node, index, (candidate) => candidate.attrs.type === "FILE_URL");
}

export function isNodeFrozen(node: Konva.Node, index: NodeIndex): boolean {
  return !!findHost(node, index, (candidate) => candidate.attrs.locked === true);
}

export function lockedHost(node: Konva.Node, index: NodeIndex) {
  return findHost(
    node,
    index,
    (candidate) => candidate !== node && candidate.attrs.locked === true
  );
}

/** The first of `hosts` that `node` belongs to (through its host chain), other than itself. */
export function hostAmong(node: Konva.Node, index: NodeIndex, hosts: ReadonlySet<Konva.Node>) {
  return findHost(node, index, (candidate) => candidate !== node && hosts.has(candidate));
}

export function reportFrozenSelection(
  ornate: Pick<CogniteOrnate, "stage" | "layers">,
  nodes: readonly Konva.Node[]
) {
  const index = buildNodeIndex(ornate);
  reportLockedAttempt(
    ornate,
    nodes.some((n) => attachmentSheet(n, index)?.attrs.locked !== true && isNodeFrozen(n, index))
  );
}

export function partitionFrozen(
  nodes: readonly Konva.Node[],
  index: NodeIndex
): { movable: Konva.Node[]; frozen: Konva.Node[] } {
  const movable: Konva.Node[] = [];
  const frozen: Konva.Node[] = [];
  for (const node of nodes) {
    (isNodeFrozen(node, index) ? frozen : movable).push(node);
  }
  return { movable, frozen };
}

/** True when there is at least one node and every one of them is frozen. */
export function allFrozen(nodes: readonly Konva.Node[], index: NodeIndex): boolean {
  return nodes.length > 0 && nodes.every((n) => isNodeFrozen(n, index));
}

/**
 * True when a shape started on `target` would belong to a frozen unit: the target is frozen, or
 * the group a drawing tool puts the new shape in (`attachedToGroup` / `groupId`) is.
 */
export function isFrozenDrawTarget(target: Konva.Node, index: NodeIndex): boolean {
  if (attachmentSheet(target, index)?.attrs.locked === true) return true;
  const groupId = target.attrs?.attachedToGroup || target.attrs?.groupId;
  if (!groupId) return false;
  return (index.get(String(groupId)) ?? []).some(
    (group) => attachmentSheet(group, index)?.attrs.locked === true
  );
}
