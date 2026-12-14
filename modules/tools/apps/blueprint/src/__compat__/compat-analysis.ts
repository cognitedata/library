import type { RecordedCall } from "./replay-client";

/**
 * Pure helpers of the compatibility suite: index what a recording says is stored, and describe
 * the differences between two JSON values / shape trees / upsert items. They know nothing about
 * customer data; the suite classifies the differences they report.
 */

export type StoredInstance = {
  instanceType: "node" | "edge";
  space: string;
  externalId: string;
  /** Properties per view, keyed `<externalId>/<version>`. */
  views: Record<string, Record<string, unknown>>;
  type?: { space: string; externalId: string };
  startNode?: { space: string; externalId: string };
  endNode?: { space: string; externalId: string };
};

export const instanceKey = (item: { space: string; externalId: string }): string =>
  `${item.space}:${item.externalId}`;

function isInstance(value: unknown): value is {
  instanceType: "node" | "edge";
  space: string;
  externalId: string;
  properties?: Record<string, Record<string, Record<string, unknown>>>;
  type?: { space: string; externalId: string };
  startNode?: { space: string; externalId: string };
  endNode?: { space: string; externalId: string };
} {
  if (value === null || typeof value !== "object") return false;
  const v = value as Record<string, unknown>;
  return (
    (v.instanceType === "node" || v.instanceType === "edge") &&
    typeof v.space === "string" &&
    typeof v.externalId === "string"
  );
}

function collectInstances(value: unknown, into: Map<string, StoredInstance>): void {
  if (Array.isArray(value)) {
    for (const item of value) collectInstances(item, into);
    return;
  }
  if (value === null || typeof value !== "object") return;
  if (isInstance(value)) {
    const key = instanceKey(value);
    const existing: StoredInstance = into.get(key) ?? {
      instanceType: value.instanceType,
      space: value.space,
      externalId: value.externalId,
      views: {},
    };
    for (const byView of Object.values(value.properties ?? {})) {
      for (const [viewKey, props] of Object.entries(byView ?? {})) {
        existing.views[viewKey] = { ...(existing.views[viewKey] ?? {}), ...props };
      }
    }
    if (value.type) existing.type = value.type;
    if (value.startNode) existing.startNode = value.startNode;
    if (value.endNode) existing.endNode = value.endNode;
    into.set(key, existing);
    return;
  }
  for (const child of Object.values(value)) collectInstances(child, into);
}

/** Every node and edge the recorded reads returned, merged per instance. */
export function indexStoredInstances(calls: readonly RecordedCall[]): Map<string, StoredInstance> {
  const stored = new Map<string, StoredInstance>();
  for (const call of calls) {
    if (call.path.startsWith("instancesApi.") || call.result === undefined) continue;
    collectInstances(call.result, stored);
  }
  return stored;
}

/** One difference between two JSON values: where, and whether the value was added/removed/changed. */
export type LeafDiff = {
  path: string;
  kind: "added" | "removed" | "changed";
  before?: unknown;
  after?: unknown;
};

/** Missing, null and an empty list/object all mean "nothing there" once a shape is loaded. */
const isMissing = (v: unknown): boolean =>
  v === undefined ||
  v === null ||
  (Array.isArray(v) && v.length === 0) ||
  (typeof v === "object" &&
    !Array.isArray(v) &&
    v !== null &&
    Object.keys(v as Record<string, unknown>).length === 0);

function sameNumber(a: number, b: number): boolean {
  if (Object.is(a, b)) return true;
  if (!Number.isFinite(a) || !Number.isFinite(b)) return false;
  return Math.abs(a - b) <= 1e-9 * Math.max(1, Math.abs(a), Math.abs(b));
}

/**
 * Leaf differences between two JSON values. `null`, `undefined`, a missing key and an empty list or
 * object are the same;
 * numbers match within 1e-9 (relative); arrays compare by index.
 */
export function deepDiff(
  before: unknown,
  after: unknown,
  path = "",
  out: LeafDiff[] = []
): LeafDiff[] {
  if (isMissing(before) && isMissing(after)) return out;
  if (isMissing(before)) {
    out.push({ path, kind: "added", after });
    return out;
  }
  if (isMissing(after)) {
    out.push({ path, kind: "removed", before });
    return out;
  }
  if (typeof before === "number" && typeof after === "number") {
    if (!sameNumber(before, after)) out.push({ path, kind: "changed", before, after });
    return out;
  }
  if (Array.isArray(before) && Array.isArray(after)) {
    const length = Math.max(before.length, after.length);
    for (let i = 0; i < length; i += 1) deepDiff(before[i], after[i], `${path}[${i}]`, out);
    return out;
  }
  if (
    typeof before === "object" &&
    typeof after === "object" &&
    !Array.isArray(before) &&
    !Array.isArray(after)
  ) {
    const b = before as Record<string, unknown>;
    const a = after as Record<string, unknown>;
    for (const key of new Set([...Object.keys(b), ...Object.keys(a)])) {
      deepDiff(b[key], a[key], path ? `${path}.${key}` : key, out);
    }
    return out;
  }
  if (before !== after) out.push({ path, kind: "changed", before, after });
  return out;
}

/** `shapeConfig.children[3].attrs.x` -> `shapeConfig.children[].attrs.x`, so equal causes group. */
export const collapseIndices = (path: string): string => path.replace(/\[\d+\]/g, "[]");

export type InstanceDiff = {
  key: string;
  instanceType: "node" | "edge";
  viewKey: string;
  /** The instance is not in the recording at all. */
  isNew: boolean;
  diffs: LeafDiff[];
};

type UpsertItemLike = {
  instanceType: "node" | "edge";
  space: string;
  externalId: string;
  type?: { space: string; externalId: string };
  startNode?: { space: string; externalId: string };
  endNode?: { space: string; externalId: string };
  sources?: Array<{
    source: { externalId: string; version: string };
    properties: Record<string, unknown>;
  }>;
};

/** What an upsert item would change on the stored instance (all properties it carries). */
export function diffUpsertItem(
  item: UpsertItemLike,
  stored: ReadonlyMap<string, StoredInstance>
): InstanceDiff[] {
  const key = instanceKey(item);
  const existing = stored.get(key);
  const sources = item.sources ?? [];
  if (sources.length === 0) {
    const edgeDiffs: LeafDiff[] = [];
    if (existing && item.instanceType === "edge") {
      deepDiff(existing.startNode, item.startNode, "startNode", edgeDiffs);
      deepDiff(existing.endNode, item.endNode, "endNode", edgeDiffs);
      deepDiff(existing.type, item.type, "type", edgeDiffs);
    }
    return [
      {
        key,
        instanceType: item.instanceType,
        viewKey: "(edge)",
        isNew: !existing,
        diffs: edgeDiffs,
      },
    ];
  }
  return sources.map((source) => {
    const viewKey = `${source.source.externalId}/${source.source.version}`;
    const storedProps = existing?.views[viewKey];
    // An upsert merges: a property the item does not carry is left as stored.
    const diffs: LeafDiff[] = [];
    if (existing && storedProps) {
      for (const [name, value] of Object.entries(source.properties)) {
        // `undefined` is dropped when the item is serialized: nothing is sent.
        if (value !== undefined) deepDiff(storedProps[name], value, name, diffs);
      }
    }
    return {
      key,
      instanceType: item.instanceType,
      viewKey,
      isNew: !existing || !storedProps,
      diffs,
    };
  });
}

/** Ornate export node as the harness reads it. */
export type ShapeNode = {
  className?: string;
  attrs?: Record<string, unknown>;
  children?: ShapeNode[];
  id?: string;
};

export type FlatShape = {
  id: string;
  parentId: string | undefined;
  className: string | undefined;
  attrs: Record<string, unknown>;
  childIds: string[];
};

/** Every shape of a tree by id; a repeated id gets `#2`, `#3`... so none is dropped. */
export function flattenShapeTree(roots: readonly ShapeNode[] | undefined): Map<string, FlatShape> {
  const flat = new Map<string, FlatShape>();
  const walk = (node: ShapeNode, parentId: string | undefined, fallback: string): string => {
    const raw = node.attrs?.id ?? node.id;
    const base = typeof raw === "string" && raw.length > 0 ? raw : fallback;
    let id = base;
    for (let n = 2; flat.has(id); n += 1) id = `${base}#${n}`;
    const entry: FlatShape = {
      id,
      parentId,
      className: node.className,
      attrs: node.attrs ?? {},
      childIds: [],
    };
    flat.set(id, entry);
    (node.children ?? []).forEach((child, i) => {
      entry.childIds.push(walk(child, id, `${id}/child-${i}`));
    });
    return id;
  };
  (roots ?? []).forEach((root, i) => {
    walk(root, undefined, `root-${i}`);
  });
  return flat;
}

export type ShapeDiff = {
  id: string;
  kind: "lost" | "gained" | "changed";
  className?: string;
  type?: unknown;
  diffs: LeafDiff[];
  before?: FlatShape;
  after?: FlatShape;
};

/** Differences between two shape trees, shape by shape (`attrs` leaf by leaf). */
export function diffShapeTrees(
  before: readonly ShapeNode[] | undefined,
  after: readonly ShapeNode[] | undefined
): ShapeDiff[] {
  const a = flattenShapeTree(before);
  const b = flattenShapeTree(after);
  const out: ShapeDiff[] = [];
  for (const [id, shape] of a) {
    const other = b.get(id);
    if (!other) {
      out.push({
        id,
        kind: "lost",
        className: shape.className,
        type: shape.attrs.type,
        diffs: [],
        before: shape,
      });
      continue;
    }
    const diffs: LeafDiff[] = [];
    if (shape.className !== other.className) {
      diffs.push({
        path: "className",
        kind: "changed",
        before: shape.className,
        after: other.className,
      });
    }
    if (shape.parentId !== other.parentId) {
      diffs.push({
        path: "parent",
        kind: "changed",
        before: shape.parentId,
        after: other.parentId,
      });
    }
    deepDiff(shape.attrs, other.attrs, "attrs", diffs);
    if (diffs.length > 0) {
      out.push({
        id,
        kind: "changed",
        className: shape.className,
        type: shape.attrs.type,
        diffs,
        before: shape,
        after: other,
      });
    }
  }
  for (const [id, shape] of b) {
    if (a.has(id)) continue;
    out.push({
      id,
      kind: "gained",
      className: shape.className,
      type: shape.attrs.type,
      diffs: [],
      after: shape,
    });
  }
  return out;
}

/** Counts by key, for the reports. */
export function tally(keys: Iterable<string>): Record<string, number> {
  const counts: Record<string, number> = {};
  for (const key of keys) counts[key] = (counts[key] ?? 0) + 1;
  return Object.fromEntries(Object.entries(counts).sort(([a], [b]) => a.localeCompare(b)));
}
