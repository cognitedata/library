import isEqual from "lodash/isEqual";

import type { OrnateExport, OrnateShapeObject } from "../ornate";
import { SELECTION_RUNTIME_ATTRS } from "../runtime-attrs";
import type { OrnateShapeConfig } from "../shapes";

/**
 * Canvas history works on diffs between two snapshots of `ornate.export()`.
 *
 * A snapshot flattens the export tree into one record per node, keyed by `attrs.id` (or by a
 * positional key for the rare node without an id). Diffs therefore stay small (only what changed)
 * and apply as a three-way merge: only the attributes an entry touched are written back, so
 * unrelated runtime/system changes made since are preserved.
 */

/** Attrs that are runtime-only and never part of an undoable change. */
export const HISTORY_IGNORED_ATTRS: ReadonlySet<string> = new Set([
  "visible",
  "draggable",
  "listening",
  "_originalAttrs",
  "expression",
  ...SELECTION_RUNTIME_ATTRS,
]);

export type NodeRec = {
  key: string;
  /** `layer:<layerKey>` for top-level nodes, otherwise the key of the parent node. */
  parentKey: string;
  className: string;
  attrs: Record<string, unknown>;
};

export type Snapshot = {
  nodes: Map<string, NodeRec>;
  /** Ordered child keys per parent key (draw order, bottom to top). */
  order: Map<string, string[]>;
};

export type AttrChange = { before: unknown; after: unknown };

export type NodeChange =
  | { kind: "add"; after: NodeRec }
  | { kind: "remove"; before: NodeRec }
  /** Same key, but the node is now a different kind of shape (class or `attrs.type`). */
  | { kind: "replace"; before: NodeRec; after: NodeRec }
  | {
      kind: "change";
      attrs: Record<string, AttrChange>;
      parent?: { before: string; after: string };
    };

export type OrderChange = { before: string[]; after: string[] };

export type SnapshotDiff = {
  nodes: Map<string, NodeChange>;
  order: Map<string, OrderChange>;
};

export const layerParentKey = (layerKey: string): string => `layer:${layerKey}`;

export function nodeKeyFor(
  attrId: unknown,
  parentKey: string,
  index: number,
  className: string
): string {
  if (typeof attrId === "string" && attrId.length > 0) {
    return attrId;
  }
  if (typeof attrId === "number") {
    return String(attrId);
  }
  return `@${parentKey}#${index}:${className}`;
}

export type KeyAllocator = (
  id: unknown,
  parentKey: string,
  index: number,
  className: string,
  type: unknown
) => string;

/**
 * Keys must be unique per node or the snapshot silently merges them. Real canvases do have
 * duplicate ids: a file card and the Group its drawing tools create share the file's id. A key must
 * also not change when a duplicate appears (the card would look "removed"), so a wrapper Group that
 * shares its id with another node gets a `~GROUP` suffix (decided by ids, not draw order) and any
 * other leftover duplicate a `#n` suffix in walk order.
 * Create one allocator per walk; snapshots and the live index walk in the same order.
 */
export function createKeyAllocator(nonGroupIds: ReadonlySet<string>): KeyAllocator {
  const used = new Set<string>();
  return (id, parentKey, index, className, type) => {
    const base = nodeKeyFor(id, parentKey, index, className);
    let key = type === "GROUP" && nonGroupIds.has(base) ? `${base}~GROUP` : base;
    if (used.has(key)) {
      let n = 2;
      while (used.has(`${key}#${n}`)) n++;
      key = `${key}#${n}`;
    }
    used.add(key);
    return key;
  };
}

/** Ids carried by nodes that are not tool wrapper Groups (feed every tracked node). */
export function noteNonGroupId(ids: Set<string>, id: unknown, type: unknown): void {
  if (type === "GROUP") return;
  if (typeof id === "string" && id.length > 0) ids.add(id);
  else if (typeof id === "number") ids.add(String(id));
}

/** Drop runtime-only attrs and non-serializable values. */
export function cleanAttrs(
  attrs: Record<string, unknown> | OrnateShapeConfig | undefined
): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  if (!attrs) return out;
  for (const [k, v] of Object.entries(attrs)) {
    if (HISTORY_IGNORED_ATTRS.has(k)) continue;
    if (typeof v === "function") continue;
    if (v === undefined) continue;
    out[k] = v;
  }
  return out;
}

export function buildSnapshot(byLayer: Record<string, OrnateExport>): Snapshot {
  const nodes = new Map<string, NodeRec>();
  const order = new Map<string, string[]>();

  const nonGroupIds = new Set<string>();
  const note = (obj: OrnateShapeObject) => {
    noteNonGroupId(nonGroupIds, obj.attrs?.id, obj.attrs?.type);
    if (obj.attrs?.type === "FILE_URL") return;
    (obj.children ?? []).filter((c) => !c.attrs?.preventSerialize).forEach(note);
  };
  for (const objs of Object.values(byLayer)) {
    objs.filter((o) => !o.attrs?.preventSerialize).forEach(note);
  }
  const allocateKey = createKeyAllocator(nonGroupIds);

  const visit = (obj: OrnateShapeObject, parentKey: string, index: number, keys: string[]) => {
    const key = allocateKey(obj.attrs?.id, parentKey, index, obj.className, obj.attrs?.type);
    keys.push(key);
    nodes.set(key, {
      key,
      parentKey,
      className: obj.className,
      attrs: cleanAttrs(obj.attrs),
    });
    // FILE_URL children are runtime pixels (cleared by export); never tracked.
    const children = (obj.children ?? []).filter((c) => !c.attrs?.preventSerialize);
    if (obj.attrs?.type === "FILE_URL" || children.length === 0) {
      return;
    }
    const childKeys: string[] = [];
    children.forEach((c, i) => visit(c, key, i, childKeys));
    order.set(key, childKeys);
  };

  for (const [layerKey, objs] of Object.entries(byLayer)) {
    const parentKey = layerParentKey(layerKey);
    const keys: string[] = [];
    objs.filter((o) => !o.attrs?.preventSerialize).forEach((o, i) => visit(o, parentKey, i, keys));
    order.set(parentKey, keys);
  }
  return { nodes, order };
}

function diffAttrs(
  before: Record<string, unknown>,
  after: Record<string, unknown>
): Record<string, AttrChange> {
  const out: Record<string, AttrChange> = {};
  const keys = new Set([...Object.keys(before), ...Object.keys(after)]);
  for (const k of keys) {
    if (!isEqual(before[k], after[k])) {
      out[k] = { before: before[k], after: after[k] };
    }
  }
  return out;
}

/** A key that now holds a different kind of node cannot be patched attribute by attribute. */
export function isTypeChange(a: NodeRec, b: NodeRec): boolean {
  return a.className !== b.className || a.attrs.type !== b.attrs.type;
}

export function diffSnapshots(a: Snapshot, b: Snapshot): SnapshotDiff {
  const nodes = new Map<string, NodeChange>();
  const order = new Map<string, OrderChange>();

  for (const [key, rec] of a.nodes) {
    const next = b.nodes.get(key);
    if (!next) {
      nodes.set(key, { kind: "remove", before: rec });
      continue;
    }
    if (isTypeChange(rec, next)) {
      nodes.set(key, { kind: "replace", before: rec, after: next });
      continue;
    }
    const attrs = diffAttrs(rec.attrs, next.attrs);
    const parentChanged = rec.parentKey !== next.parentKey;
    if (Object.keys(attrs).length > 0 || parentChanged) {
      nodes.set(key, {
        kind: "change",
        attrs,
        ...(parentChanged ? { parent: { before: rec.parentKey, after: next.parentKey } } : {}),
      });
    }
  }
  for (const [key, rec] of b.nodes) {
    if (!a.nodes.has(key)) {
      nodes.set(key, { kind: "add", after: rec });
    }
  }

  const parents = new Set([...a.order.keys(), ...b.order.keys()]);
  for (const p of parents) {
    const before = a.order.get(p) ?? [];
    const after = b.order.get(p) ?? [];
    if (!isEqual(before, after)) {
      order.set(p, { before, after });
    }
  }
  return { nodes, order };
}

export function isEmptyDiff(d: SnapshotDiff): boolean {
  return d.nodes.size === 0 && d.order.size === 0;
}

export function invertDiff(d: SnapshotDiff): SnapshotDiff {
  const nodes = new Map<string, NodeChange>();
  for (const [key, c] of d.nodes) {
    if (c.kind === "add") {
      nodes.set(key, { kind: "remove", before: c.after });
    } else if (c.kind === "remove") {
      nodes.set(key, { kind: "add", after: c.before });
    } else if (c.kind === "replace") {
      nodes.set(key, { kind: "replace", before: c.after, after: c.before });
    } else {
      const attrs: Record<string, AttrChange> = {};
      for (const [k, v] of Object.entries(c.attrs)) {
        attrs[k] = { before: v.after, after: v.before };
      }
      nodes.set(key, {
        kind: "change",
        attrs,
        ...(c.parent ? { parent: { before: c.parent.after, after: c.parent.before } } : {}),
      });
    }
  }
  const order = new Map<string, OrderChange>();
  for (const [p, o] of d.order) {
    order.set(p, { before: o.after, after: o.before });
  }
  return { nodes, order };
}

function patchAttrs(
  base: Record<string, unknown>,
  changes: Record<string, AttrChange>,
  side: "before" | "after"
): Record<string, unknown> {
  const out = { ...base };
  for (const [k, v] of Object.entries(changes)) {
    const val = v[side];
    if (val === undefined) {
      delete out[k];
    } else {
      out[k] = val;
    }
  }
  return out;
}

function composeNode(c1: NodeChange, c2: NodeChange): NodeChange | undefined {
  if (c1.kind === "replace") {
    if (c2.kind === "remove") return { kind: "remove", before: c1.before };
    if (c2.kind === "add") return c2;
    if (c2.kind === "replace") {
      return isTypeChange(c1.before, c2.after) || !isEqual(c1.before.attrs, c2.after.attrs)
        ? { kind: "replace", before: c1.before, after: c2.after }
        : undefined;
    }
    return {
      kind: "replace",
      before: c1.before,
      after: {
        ...c1.after,
        parentKey: c2.parent?.after ?? c1.after.parentKey,
        attrs: patchAttrs(c1.after.attrs, c2.attrs, "after"),
      },
    };
  }
  if (c2.kind === "replace") {
    if (c1.kind === "add") return { kind: "add", after: c2.after };
    if (c1.kind === "remove") return c1;
    return {
      kind: "replace",
      before: {
        ...c2.before,
        parentKey: c1.parent?.before ?? c2.before.parentKey,
        attrs: patchAttrs(c2.before.attrs, c1.attrs, "before"),
      },
      after: c2.after,
    };
  }
  if (c1.kind === "add") {
    if (c2.kind === "remove") return undefined;
    if (c2.kind === "change") {
      return {
        kind: "add",
        after: {
          ...c1.after,
          parentKey: c2.parent?.after ?? c1.after.parentKey,
          attrs: patchAttrs(c1.after.attrs, c2.attrs, "after"),
        },
      };
    }
    return c2;
  }
  if (c1.kind === "remove") {
    if (c2.kind === "add") {
      if (isTypeChange(c1.before, c2.after)) {
        return { kind: "replace", before: c1.before, after: c2.after };
      }
      const attrs = diffAttrs(c1.before.attrs, c2.after.attrs);
      const parentChanged = c1.before.parentKey !== c2.after.parentKey;
      if (Object.keys(attrs).length === 0 && !parentChanged) return undefined;
      return {
        kind: "change",
        attrs,
        ...(parentChanged
          ? { parent: { before: c1.before.parentKey, after: c2.after.parentKey } }
          : {}),
      };
    }
    return c1;
  }
  // c1 is a change
  if (c2.kind === "remove") {
    return {
      kind: "remove",
      before: {
        ...c2.before,
        parentKey: c1.parent?.before ?? c2.before.parentKey,
        attrs: patchAttrs(c2.before.attrs, c1.attrs, "before"),
      },
    };
  }
  if (c2.kind === "add") return c2;
  const attrs: Record<string, AttrChange> = {};
  for (const k of new Set([...Object.keys(c1.attrs), ...Object.keys(c2.attrs)])) {
    const before = k in c1.attrs ? c1.attrs[k].before : c2.attrs[k].before;
    const after = k in c2.attrs ? c2.attrs[k].after : c1.attrs[k].after;
    if (!isEqual(before, after)) {
      attrs[k] = { before, after };
    }
  }
  const pBefore = c1.parent?.before ?? c2.parent?.before;
  const pAfter = c2.parent?.after ?? c1.parent?.after;
  const parent = pBefore !== undefined && pAfter !== undefined && pBefore !== pAfter;
  if (Object.keys(attrs).length === 0 && !parent) return undefined;
  return {
    kind: "change",
    attrs,
    ...(parent ? { parent: { before: pBefore as string, after: pAfter as string } } : {}),
  };
}

/** Diff of A→C given A→B (`d1`) and B→C (`d2`). */
export function composeDiffs(d1: SnapshotDiff, d2: SnapshotDiff): SnapshotDiff {
  const nodes = new Map<string, NodeChange>();
  for (const key of new Set([...d1.nodes.keys(), ...d2.nodes.keys()])) {
    const c1 = d1.nodes.get(key);
    const c2 = d2.nodes.get(key);
    if (c1 && c2) {
      const merged = composeNode(c1, c2);
      if (merged) nodes.set(key, merged);
    } else if (c1 || c2) {
      nodes.set(key, (c1 ?? c2) as NodeChange);
    }
  }
  const order = new Map<string, OrderChange>();
  for (const p of new Set([...d1.order.keys(), ...d2.order.keys()])) {
    const o1 = d1.order.get(p);
    const o2 = d2.order.get(p);
    const before = o1?.before ?? (o2 as OrderChange).before;
    const after = o2?.after ?? (o1 as OrderChange).after;
    if (!isEqual(before, after)) {
      order.set(p, { before, after });
    }
  }
  return { nodes, order };
}

/** Keys of nodes whose attributes/parent changed or that were added/removed. */
export function changedKeys(d: SnapshotDiff): string[] {
  return [...d.nodes.keys()];
}

export function diffHasStructuralChange(d: SnapshotDiff): boolean {
  for (const c of d.nodes.values()) {
    if (c.kind !== "change" || c.parent) return true;
  }
  return false;
}
