import type Konva from "konva";

import { applySerializableOrder, serializableChildren } from "./stack-utils";

/**
 * Opt-in persisted stacking order.
 *
 * Draw order is not persisted today (it is implied by import order). `zOrder` is a fractional key
 * stored in the node's attrs (so inside `shapeConfig` JSON - no DMS schema change):
 *
 * - Legacy blueprints have no `zOrder` and load/render exactly as they do today. Nothing is
 *   normalized on load.
 * - The first arrange stamps the current on-screen order as-is, then only the arranged items get
 *   new keys (longest-increasing-subsequence + midpoint keys), so only they are upserted.
 * - Load sorts by `zOrder` in one pass (after the files-first import). Nodes without a key
 *   (created after stamping) stay above keyed ones in their existing relative order.
 */

export const Z_ORDER_ATTR = "zOrder";
export const Z_ORDER_STEP = 1024;
/** Below this gap between neighbours a midpoint is no longer reliable: renormalize. */
const MIN_GAP = 1e-6;

export const getZOrder = (node: Konva.Node): number | undefined => {
  const v = node.attrs[Z_ORDER_ATTR];
  return typeof v === "number" && Number.isFinite(v) ? v : undefined;
};

/** True once any serializable child of `container` carries a `zOrder` key. */
export function hasStampedZOrder(container: Konva.Container): boolean {
  return serializableChildren(container).some((n) => getZOrder(n) !== undefined);
}

/** Indices (into `keys`) of one longest strictly-increasing subsequence of the defined keys. */
export function longestIncreasingSubsequence(keys: (number | undefined)[]): Set<number> {
  const idx: number[] = [];
  keys.forEach((k, i) => {
    if (k !== undefined) idx.push(i);
  });
  const tails: number[] = []; // indices into idx
  const prev = new Array<number>(idx.length).fill(-1);
  idx.forEach((original, pos) => {
    const key = keys[original] as number;
    let lo = 0;
    let hi = tails.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if ((keys[idx[tails[mid]]] as number) < key) lo = mid + 1;
      else hi = mid;
    }
    prev[pos] = lo > 0 ? tails[lo - 1] : -1;
    tails[lo] = pos;
  });
  const result = new Set<number>();
  let cur = tails.length > 0 ? tails[tails.length - 1] : -1;
  while (cur >= 0) {
    result.add(idx[cur]);
    cur = prev[cur];
  }
  return result;
}

/**
 * Compute keys for `order` (bottom to top). Nodes in the LIS of their existing keys keep them;
 * the rest get evenly spaced keys between their kept neighbours. Returns only the changes.
 */
export function assignZOrderKeys(
  order: readonly Konva.Node[],
  existing: (node: Konva.Node) => number | undefined = getZOrder
): Map<Konva.Node, number> {
  const keys = order.map(existing);
  const keep = longestIncreasingSubsequence(keys);
  const changes = new Map<Konva.Node, number>();

  const lastKept = (() => {
    let max = 0;
    for (const i of keep) max = Math.max(max, keys[i] as number);
    return max;
  })();

  let i = 0;
  while (i < order.length) {
    if (keep.has(i)) {
      i++;
      continue;
    }
    let j = i;
    while (j < order.length && !keep.has(j)) j++;
    const lower = i > 0 ? (keys[i - 1] ?? changes.get(order[i - 1]) ?? 0) : 0;
    const keptAfter = j < order.length ? (keys[j] as number) : undefined;
    const upper = keptAfter ?? Math.max(lower, lastKept) + Z_ORDER_STEP * (j - i + 1);
    const count = j - i;
    const gap = (upper - lower) / (count + 1);
    if (gap < MIN_GAP) {
      return renormalizeKeys(order);
    }
    for (let k = 0; k < count; k++) {
      changes.set(order[i + k], lower + gap * (k + 1));
    }
    i = j;
  }
  return changes;
}

function renormalizeKeys(order: readonly Konva.Node[]): Map<Konva.Node, number> {
  const changes = new Map<Konva.Node, number>();
  order.forEach((n, i) => {
    const key = (i + 1) * Z_ORDER_STEP;
    if (getZOrder(n) !== key) changes.set(n, key);
  });
  return changes;
}

/**
 * Persist the stacking change `before` -> `after` of one container.
 * The first time (no keys yet) the current order is stamped as-is first, so only genuinely moved
 * nodes differ from it afterwards.
 */
export function stampZOrderForArrange(
  before: readonly Konva.Node[],
  after: readonly Konva.Node[]
): Konva.Node[] {
  const touched = new Set<Konva.Node>();
  const virtual = new Map<Konva.Node, number>();
  if (!before.some((n) => getZOrder(n) !== undefined)) {
    before.forEach((n, i) => {
      virtual.set(n, (i + 1) * Z_ORDER_STEP);
      touched.add(n);
    });
  }
  const existing = (n: Konva.Node) => virtual.get(n) ?? getZOrder(n);
  const changes = assignZOrderKeys(after, existing);

  // Apply: stamped-as-is keys first, then the new keys.
  for (const [n, key] of virtual) n.setAttr(Z_ORDER_ATTR, key);
  for (const [n, key] of changes) {
    n.setAttr(Z_ORDER_ATTR, key);
    touched.add(n);
  }
  return [...touched];
}

/**
 * One-pass sort of `container` by `zOrder`. No-op for legacy containers (no keys), so existing
 * blueprints keep their order. Un-keyed nodes stay above keyed ones, in their current order.
 */
export function sortContainerByZOrder(container: Konva.Container): boolean {
  const children = serializableChildren(container);
  if (!children.some((n) => getZOrder(n) !== undefined)) return false;
  const keyed = children
    .map((n, i) => ({ n, i, k: getZOrder(n) }))
    .filter((e): e is { n: Konva.Node; i: number; k: number } => e.k !== undefined)
    .sort((a, b) => a.k - b.k || a.i - b.i)
    .map((e) => e.n);
  const unkeyed = children.filter((n) => getZOrder(n) === undefined);
  const next = [...keyed, ...unkeyed];
  if (next.every((n, i) => n === children[i])) return false;
  applySerializableOrder(container, next);
  return true;
}

/**
 * Same ordering as `sortContainerByZOrder`, for plain export/DMS data (siblings of one parent).
 * Returns `items` unchanged (same reference) when none carries a `zOrder` key, so legacy data
 * keeps its stored order.
 */
export function sortSiblingsByZOrderAttr<T extends { attrs?: unknown }>(items: T[]): T[] {
  const keyOf = (item: T): number | undefined => {
    const attrs = item.attrs as Record<string, unknown> | undefined;
    const v = attrs?.[Z_ORDER_ATTR];
    return typeof v === "number" && Number.isFinite(v) ? v : undefined;
  };
  if (!items.some((it) => keyOf(it) !== undefined)) return items;
  const keyed = items
    .map((it, i) => ({ it, i, k: keyOf(it) }))
    .filter((e): e is { it: T; i: number; k: number } => e.k !== undefined)
    .sort((a, b) => a.k - b.k || a.i - b.i)
    .map((e) => e.it);
  const unkeyed = items.filter((it) => keyOf(it) === undefined);
  return [...keyed, ...unkeyed];
}
