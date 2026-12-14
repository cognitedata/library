import type { BlueprintDefinition } from "@/Blueprint/typings";
import { normalizeAsLoaded } from "@/Blueprint/utils/blueprint-load-normalize";
import { isDrawingWrapperId } from "@/Blueprint/utils/pending-save/drawing-wrapper-id";
import { withoutToggleFlags } from "@/Blueprint/utils/rule-toggle-utils";
import { type OrnateShapeObject, flattenOrnateExport } from "@/ornate/ornate";

/**
 * Hashes of the last state DMS confirmed. The merge compares a draft and a fresh server load to
 * this to tell "changed by me" from "changed by someone else".
 *
 * Keys (see `draftItemKeys`): `s:<shapeId>`, `c:<wrapperId>/<childId>` for children of drawing
 * wrappers, `rg:`, `rb:`, `ts:`, `f:` for list fields, `srg:`/`sty:` for per-shape records and
 * `n:<field>` for plain fields. Shapes live in `shapes`, everything else in `fields`.
 *
 * Hashes are of the definition as a load gives it (`normalizeAsLoaded`, shapes without Konva's
 * default stroke width). Bases written by older builds hashed the items as they were; the merge
 * accepts either (`DraftItem.legacyHash`). The stored format is the same either way.
 */
export type DraftBase = {
  shapes: Record<string, string>;
  fields: Record<string, string>;
};

/** A single comparable item of a blueprint definition. */
export type DraftItem<T = unknown> = {
  key: string;
  /** Human-readable label for the conflict dialog. */
  label: string;
  value: T;
  /** Hash of the item as a load gives it: what "same" means. */
  hash: string;
  /**
   * Hash of the item exactly as it was given, before any normalisation: how older builds hashed
   * their bases. Only used to recognise an unchanged item against such a base.
   */
  legacyHash?: string;
};

const SKIPPED_KEYS = new Set(["zIndex"]);

/** Deep, key-sorted JSON that ignores what never reaches DMS (functions, undefined, NaN). */
function canonical(value: unknown, seen: WeakSet<object>): unknown {
  if (typeof value === "number") return Number.isFinite(value) ? value : 0;
  if (typeof value === "bigint") return `${value}n`;
  if (typeof value === "function" || typeof value === "symbol") return undefined;
  if (value === null || typeof value !== "object") return value;
  if (seen.has(value)) return "[Circular]";
  seen.add(value);
  try {
    if (Array.isArray(value)) {
      return value.filter((v) => typeof v !== "function").map((v) => canonical(v, seen));
    }
    const source = value as Record<string, unknown>;
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(source).sort()) {
      if (SKIPPED_KEYS.has(key)) continue;
      const next = canonical(source[key], seen);
      if (next !== undefined) out[key] = next;
    }
    return out;
  } finally {
    seen.delete(value);
  }
}

/** cyrb53: small, fast, well-distributed 53-bit string hash. */
function cyrb53(str: string): string {
  let h1 = 0xdeadbeef;
  let h2 = 0x41c6ce57;
  for (let i = 0; i < str.length; i++) {
    const ch = str.charCodeAt(i);
    h1 = Math.imul(h1 ^ ch, 2654435761);
    h2 = Math.imul(h2 ^ ch, 1597334677);
  }
  h1 = Math.imul(h1 ^ (h1 >>> 16), 2246822507) ^ Math.imul(h2 ^ (h2 >>> 13), 3266489909);
  h2 = Math.imul(h2 ^ (h2 >>> 16), 2246822507) ^ Math.imul(h1 ^ (h1 >>> 13), 3266489909);
  return (4294967296 * (2097151 & h2) + (h1 >>> 0)).toString(36);
}

/** Stable hash of any JSON-like value. Never throws. */
export function hashValue(value: unknown): string {
  try {
    return cyrb53(JSON.stringify(canonical(value, new WeakSet())) ?? "undefined");
  } catch {
    return cyrb53(String(value));
  }
}

/**
 * Konva leaves an attribute out of an export when it equals its default, so a stroke width of 2
 * or a rotation of 0 stored by a save and a canvas export without them are the same shape.
 */
const KONVA_DEFAULT_ATTRS: Readonly<Record<string, unknown>> = {
  x: 0,
  y: 0,
  rotation: 0,
  scaleX: 1,
  scaleY: 1,
  skewX: 0,
  skewY: 0,
  offsetX: 0,
  offsetY: 0,
  opacity: 1,
  visible: true,
  listening: true,
  draggable: false,
  strokeWidth: 2,
};

/**
 * The form a shape is compared in. A shape loaded from DMS carries a top-level `id` (the same as
 * `attrs.id`), an empty `children` list and the Konva defaults, while a canvas export of the very
 * same shape has none of them; compared as they are, every unchanged shape read as changed on
 * the server and a refresh asked about edits nobody made.
 */
function canonicalShape(shape: OrnateShapeObject): OrnateShapeObject {
  if (!shape || typeof shape !== "object") return shape;
  const {
    id: _topLevelId,
    children,
    attrs,
    ...rest
  } = shape as OrnateShapeObject & {
    id?: unknown;
  };
  const out = { ...rest } as OrnateShapeObject;
  if (attrs && typeof attrs === "object") {
    const nextAttrs: Record<string, unknown> = {};
    for (const [key, value] of Object.entries(attrs as Record<string, unknown>)) {
      if (key in KONVA_DEFAULT_ATTRS && KONVA_DEFAULT_ATTRS[key] === value) continue;
      nextAttrs[key] = value;
    }
    out.attrs = nextAttrs as OrnateShapeObject["attrs"];
  } else if (attrs !== undefined) {
    out.attrs = attrs;
  }
  if (Array.isArray(children) && children.length > 0) {
    out.children = children.map(canonicalShape);
  } else if (children !== undefined && !Array.isArray(children)) {
    out.children = children;
  }
  return out;
}

/** Hash of a shape (with its children) as a load gives it. */
export function shapeHash(shape: OrnateShapeObject): string {
  return hashValue(canonicalShape(shape));
}

export function shapeId(shape: OrnateShapeObject): string | undefined {
  const id = shape?.attrs?.id;
  return id === undefined || id === null || id === "" ? undefined : String(id);
}

export function isDrawingWrapperShape(shape: OrnateShapeObject): boolean {
  const id = shapeId(shape);
  return id !== undefined && isDrawingWrapperId(id) && Array.isArray(shape.children);
}

/** A wrapper compares by its own attributes; its children are separate items. */
export function wrapperOwnHash(shape: OrnateShapeObject): string {
  return hashValue({ className: shape.className, attrs: canonicalShape(shape).attrs });
}

function nonBlank(value: unknown): string {
  return typeof value === "string" ? value.trim() : "";
}

export function shapeLabel(shape: OrnateShapeObject): string {
  const a = (shape?.attrs ?? {}) as Record<string, unknown>;
  const type = nonBlank(a.type) || nonBlank(shape?.className) || "Shape";
  const name =
    nonBlank(a.fileName) ||
    nonBlank(a.coreTimeseriesName) ||
    nonBlank(a.coreAssetName) ||
    nonBlank(a.text).slice(0, 40) ||
    "";
  return name ? `${type}: ${name}` : type;
}

export const childKey = (wrapperId: string, childId: string): string => `c:${wrapperId}/${childId}`;

export type IndexedShapes = {
  /** Top-level shapes with a usable, unique id, in order. */
  items: DraftItem<OrnateShapeObject>[];
  /** Top-level shapes without a usable or unique id, in order. */
  loose: OrnateShapeObject[];
  /** Children of drawing wrappers, per wrapper id. */
  childrenByWrapper: Map<
    string,
    { items: DraftItem<OrnateShapeObject>[]; loose: OrnateShapeObject[] }
  >;
};

function indexList(
  shapes: OrnateShapeObject[],
  keyOf: (id: string) => string,
  hashOf: (shape: OrnateShapeObject) => string,
  legacyHashOf: (shape: OrnateShapeObject) => string
): { items: DraftItem<OrnateShapeObject>[]; loose: OrnateShapeObject[] } {
  const items: DraftItem<OrnateShapeObject>[] = [];
  const loose: OrnateShapeObject[] = [];
  const seen = new Set<string>();
  for (const shape of shapes) {
    const id = shape ? shapeId(shape) : undefined;
    if (!id || seen.has(id)) {
      if (shape) loose.push(shape);
      continue;
    }
    seen.add(id);
    items.push({
      key: keyOf(id),
      label: shapeLabel(shape),
      value: shape,
      hash: hashOf(shape),
      legacyHash: legacyHashOf(shape),
    });
  }
  return { items, loose };
}

export function indexShapes(shapes: OrnateShapeObject[] | undefined): IndexedShapes {
  const top = indexList(
    shapes ?? [],
    (id) => `s:${id}`,
    (shape) => (isDrawingWrapperShape(shape) ? wrapperOwnHash(shape) : shapeHash(shape)),
    (shape) =>
      isDrawingWrapperShape(shape)
        ? hashValue({ className: shape.className, attrs: shape.attrs })
        : hashValue(shape)
  );
  const childrenByWrapper: IndexedShapes["childrenByWrapper"] = new Map();
  for (const item of top.items) {
    if (!isDrawingWrapperShape(item.value)) continue;
    const wrapperId = shapeId(item.value) as string;
    childrenByWrapper.set(
      wrapperId,
      indexList(item.value.children ?? [], (id) => childKey(wrapperId, id), shapeHash, hashValue)
    );
  }
  return { items: top.items, loose: top.loose, childrenByWrapper };
}

function listItems<T>(
  prefix: string,
  list: T[] | undefined,
  idOf: (item: T, index: number) => string,
  labelOf: (item: T, id: string) => string,
  hashOf: (item: T) => string = hashValue
): DraftItem<T>[] {
  const out: DraftItem<T>[] = [];
  const seen = new Map<string, number>();
  (list ?? []).forEach((item, index) => {
    let id = idOf(item, index);
    const n = seen.get(id) ?? 0;
    seen.set(id, n + 1);
    if (n > 0) id = `${id}#${n}`;
    out.push({
      key: `${prefix}${id}`,
      label: labelOf(item, id),
      value: item,
      hash: hashOf(item),
    });
  });
  return out;
}

function recordItems<T>(
  prefix: string,
  record: Record<string, T> | undefined,
  labelOf: (id: string) => string
): DraftItem<T>[] {
  return Object.keys(record ?? {}).map((id) => ({
    key: `${prefix}${id}`,
    label: labelOf(id),
    value: (record as Record<string, T>)[id],
    hash: hashValue((record as Record<string, T>)[id]),
  }));
}

export const SCALAR_FIELDS = ["name", "description", "tags", "aliases"] as const;
export type ScalarField = (typeof SCALAR_FIELDS)[number];

const SCALAR_LABELS: Record<ScalarField, string> = {
  name: "Blueprint name",
  description: "Blueprint description",
  tags: "Blueprint tags",
  aliases: "Blueprint aliases",
};

/** Every non-shape item of a definition, grouped by field. */
export type IndexedFields = {
  ruleGroups: DraftItem<NonNullable<BlueprintDefinition["ruleGroups"]>[number]>[];
  ruleBundles: DraftItem<NonNullable<BlueprintDefinition["ruleBundles"]>[number]>[];
  timeSeriesTags: DraftItem<BlueprintDefinition["timeSeriesTags"][number]>[];
  nonPDFFiles: DraftItem<BlueprintDefinition["nonPDFFiles"][number]>[];
  shapeRuleGroups: DraftItem<string[]>[];
  styles: DraftItem<{ fill?: string; stroke?: string; text?: string }>[];
  scalars: DraftItem<unknown>[];
};

export function indexFields(def: BlueprintDefinition): IndexedFields {
  let labels: Map<string, string> | undefined;
  /** The shape a per-shape record belongs to, as the conflict dialog names it. */
  const shapeName = (id: string): string => {
    labels ??= new Map(
      flattenOrnateExport(def.ornateShapes)
        .map((shape) => [shapeId(shape), shapeLabel(shape)] as const)
        .filter((entry): entry is [string, string] => entry[0] !== undefined)
    );
    return labels.get(id) ?? `shape ${id}`;
  };
  return {
    ruleGroups: listItems(
      "rg:",
      def.ruleGroups,
      (g, i) => g?.id ?? `#${i}`,
      (g, id) => `Rule group: ${nonBlank(g?.name) || g?.id || id}`,
      // Which groups and rules are switched on is view state, not part of what a draft holds.
      (g) => hashValue(withoutToggleFlags(g))
    ),
    ruleBundles: listItems(
      "rb:",
      def.ruleBundles,
      (b, i) => b?.id ?? `#${i}`,
      (b, id) => `Rule bundle: ${nonBlank(b?.name) || b?.id || id}`,
      (b) => hashValue(withoutToggleFlags(b))
    ),
    timeSeriesTags: listItems(
      "ts:",
      def.timeSeriesTags,
      (t, i) => t?.id ?? `#${i}`,
      () => "Time series tag"
    ),
    nonPDFFiles: listItems(
      "f:",
      def.nonPDFFiles,
      (f, i) => String(f?.fileExternalId || f?.fileId || `#${i}`),
      () => "Sheet on blueprint"
    ),
    shapeRuleGroups: recordItems(
      "srg:",
      def.shapeRuleGroups,
      (id) => `Rule groups of ${shapeName(id)}`
    ),
    styles: recordItems(
      "sty:",
      def.defaultStyleAttributesByOrnateShapeId,
      (id) => `Default style of ${shapeName(id)}`
    ),
    scalars: SCALAR_FIELDS.map((field) => ({
      key: `n:${field}`,
      label: SCALAR_LABELS[field],
      value: def[field],
      hash: hashValue(def[field] ?? null),
    })),
  };
}

const baseCache = new WeakMap<BlueprintDefinition, DraftBase>();

/**
 * Hashes of a definition DMS is known to hold. `previousBase` and `leftOutIds` cover shapes a save
 * could not write: they are not in `def`, but DMS still holds their earlier version, so their old
 * hashes stay (otherwise they would look "added on the server" next time).
 */
export function buildDraftBase(
  def: BlueprintDefinition,
  previousBase?: DraftBase | null,
  leftOutIds?: Iterable<string>
): DraftBase {
  const useCache = !previousBase && !leftOutIds;
  if (useCache) {
    const cached = baseCache.get(def);
    if (cached) return cached;
  }
  const shapes: Record<string, string> = {};
  const loaded = normalizeAsLoaded(def).definition;
  const idx = indexShapes(loaded.ornateShapes);
  for (const item of idx.items) shapes[item.key] = item.hash;
  for (const kids of idx.childrenByWrapper.values()) {
    for (const item of kids.items) shapes[item.key] = item.hash;
  }
  if (previousBase && leftOutIds) {
    for (const id of leftOutIds) {
      const prefix = `c:${id}/`;
      for (const [key, hash] of Object.entries(previousBase.shapes)) {
        if (key === `s:${id}` || key.startsWith(prefix)) shapes[key] = hash;
      }
    }
  }

  const fields: Record<string, string> = {};
  const f = indexFields(loaded);
  for (const list of [
    f.ruleGroups,
    f.ruleBundles,
    f.timeSeriesTags,
    f.nonPDFFiles,
    f.shapeRuleGroups,
    f.styles,
    f.scalars,
  ]) {
    for (const item of list as DraftItem[]) fields[item.key] = item.hash;
  }
  const base = { shapes, fields };
  if (useCache) baseCache.set(def, base);
  return base;
}
