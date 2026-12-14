import { isSelectionWash } from "@/Blueprint/utils/annotation-targets";
import { SELECTION_RUNTIME_ATTRS } from "@/ornate/runtime-attrs";
import {
  type LeafDiff,
  type StoredInstance,
  collapseIndices,
  deepDiff,
  diffUpsertItem,
  instanceKey,
} from "./compat-analysis";
import type { UpsertItem } from "./compat-run";

/**
 * Classification of what a save payload would change on stored data.
 *
 * - identical: the payload item carries exactly what is stored.
 * - equivalent: a representation or harness difference, no change to the blueprint.
 * - repair: an intended 1.2.0 repair (broken sizes, stale lock on a sheet wrapper, rule groups of
 *   pre-1.2 asset-linked drawings).
 * - preexisting: also what 1.1.0 would write for the same stored data.
 * - unverified: not explained, and no 1.1.0 payload was given to compare with.
 * - unexpected: not explained, and 1.1.0 would not write it.
 */
export type Category =
  | "identical"
  | "equivalent"
  | "repair"
  | "preexisting"
  | "unverified"
  | "unexpected";

export type Finding = {
  category: Category;
  /** What changed, without customer values: `view:kind:path` or `new node view`. */
  signature: string;
  key: string;
  /** Why a repair or equivalence rule applied. */
  rule?: string;
};

export type ClassifyContext = {
  /** What the recording says is stored. */
  stored: ReadonlyMap<string, StoredInstance>;
  /** The 1.1.0 payload for the same stored data, by instance key; absent when not compared. */
  baseline?: ReadonlyMap<string, UpsertItem>;
  /** CanvasShape external ids whose rule groups the load-time reconcile added. */
  repairedShapeExternalIds: ReadonlySet<string>;
  /** Edges the save deletes: links the groups' scope no longer gives a linked shape (1.4.0). */
  deletedEdgeKeys?: ReadonlySet<string>;
};

type Props = Record<string, unknown>;

/** Value at `a.b[2].c`, or undefined. */
export function getAtPath(root: unknown, path: string): unknown {
  let current: unknown = root;
  for (const token of path.match(/[^.[\]]+/g) ?? []) {
    if (current === null || typeof current !== "object") return undefined;
    current = (current as Record<string, unknown>)[token];
  }
  return current;
}

const isBrokenSize = (value: unknown): boolean =>
  value === 0 || (typeof value === "number" && !Number.isFinite(value));

function propsOf(item: UpsertItem | undefined, viewKey: string): Props | undefined {
  return item?.sources?.find((s) => `${s.source.externalId}/${s.source.version}` === viewKey)
    ?.properties;
}

type LeafRule = { category: "repair" | "equivalent"; rule: string };

/** The paint base a rule (or marker look) left in a stored shape, and the key a leaf sits under. */
function storedPaintBase(
  storedProps: Props | undefined,
  path: string
): { key: string; base: Record<string, unknown> } | undefined {
  const match = /^(.*attrs)\.([^.[\]]+)$/.exec(path);
  if (!match) return undefined;
  const parent = getAtPath(storedProps, match[1]) as Props | undefined;
  const base = parent?._originalAttrs;
  return base && typeof base === "object"
    ? { key: match[2], base: base as Record<string, unknown> }
    : undefined;
}

/**
 * The wash's runtime state (selected flag, restore fill) or a wash fill stored by an older version:
 * 1.2.0 no longer saves them. `attrKey` is the attr the leaf sits under.
 */
export function isSelectionWashLeaf(attrKey: string, leaf: LeafDiff): boolean {
  if (attrKey === "fill") return leaf.kind === "changed" && isSelectionWash(leaf.before);
  return leaf.kind === "removed" && SELECTION_RUNTIME_ATTRS.includes(attrKey);
}

function isOnlyRuleEnabledMetadata(value: unknown): boolean {
  if (!value || typeof value !== "object") return false;
  const keys = Object.keys(value);
  return keys.length === 1 && keys[0] === "ruleEnabled";
}

/** Rules that explain a leaf difference without looking at 1.1.0. */
export function ruleForLeaf(
  viewKey: string,
  leaf: LeafDiff,
  payloadProps: Props,
  storedProps?: Props
): LeafRule | undefined {
  const collapsed = collapseIndices(leaf.path);
  if (viewKey.startsWith("DigitalBlueprint/") && collapsed.startsWith("updatedBy")) {
    return { category: "equivalent", rule: "updatedBy is the harness identity" };
  }
  if (viewKey.startsWith("CanvasShape/") && collapsed === "zIndex") {
    return {
      category: "equivalent",
      rule: "zIndex is the shape's position in the export and is never read back on load",
    };
  }
  if (viewKey.startsWith("DigitalBlueprint/") && collapsed === "isArchived") {
    return { category: "repair", rule: "isArchived is no longer written" };
  }
  if (/^BlueprintRule(Group|Bundle)Config\//.test(viewKey) && collapsed === "displayOrder") {
    return { category: "repair", rule: "order is the position in the list, renumbered on load" };
  }
  if (/^BlueprintRule(Group|Bundle)Config\//.test(viewKey) && collapsed === "enabled") {
    return { category: "repair", rule: "on/off is view state and is no longer written" };
  }
  // A 1.0.x rule whose metadata held only the switch: 1.2.0 leaves metadata out of the write, and
  // an upsert keeps omitted properties, so nothing the user typed is lost.
  if (
    viewKey.startsWith("BlueprintRule/") &&
    collapsed === "metadata" &&
    leaf.kind === "removed" &&
    isOnlyRuleEnabledMetadata(leaf.before)
  ) {
    return { category: "repair", rule: "on/off is view state and is no longer written" };
  }
  if (viewKey.startsWith("BlueprintRule/") && collapsed === "metadata.ruleEnabled") {
    return { category: "repair", rule: "on/off is view state and is no longer written" };
  }
  if (/(^|\.)(width|height)$/.test(collapsed) && isBrokenSize(leaf.before)) {
    if (leaf.after === 1) return { category: "repair", rule: "broken size repaired" };
    if (leaf.after === undefined || leaf.after === null) {
      return { category: "repair", rule: "broken size dropped (text, image)" };
    }
  }
  const config = payloadProps.shapeConfig as { attrs?: Props } | undefined;
  if (
    viewKey.startsWith("CanvasShape/") &&
    collapsed === "shapeConfig.attrs.locked" &&
    payloadProps.shapeType === "GROUP" &&
    config?.attrs?.wrapsFileId !== undefined
  ) {
    return { category: "repair", rule: "stale lock dropped from a sheet wrapper" };
  }
  if (viewKey.startsWith("CanvasShape/") && /(^|\.)attrs\._originalAttrs$/.test(collapsed)) {
    return { category: "repair", rule: "stale rule-paint base (_originalAttrs) no longer saved" };
  }
  // The `fill` property of a CanvasShape mirrors `attrs.fill`.
  const attrKey =
    /(^|\.)attrs\.([^.[\]]+)$/.exec(collapsed)?.[2] ?? (collapsed === "fill" ? "fill" : undefined);
  if (viewKey.startsWith("CanvasShape/") && attrKey && isSelectionWashLeaf(attrKey, leaf)) {
    return { category: "repair", rule: "selection wash no longer saved" };
  }
  if (viewKey.startsWith("CanvasShape/")) {
    const base = storedPaintBase(storedProps, leaf.path);
    if (base && (base.key in base.base || base.key === "expression")) {
      return { category: "repair", rule: "paint of a stored rule-paint base restored" };
    }
  }
  return undefined;
}

function sameValue(a: unknown, b: unknown): boolean {
  return deepDiff(a, b).length === 0;
}

/** Classifies every difference of `items` (one finding per item and view when identical). */
export function classifyPayload(items: readonly UpsertItem[], ctx: ClassifyContext): Finding[] {
  const findings: Finding[] = [];
  for (const item of items) {
    const key = instanceKey(item);
    const baselineItem = ctx.baseline?.get(key);
    for (const instanceDiff of diffUpsertItem(item, ctx.stored)) {
      const viewKey = instanceDiff.viewKey;
      const baselineProps = propsOf(baselineItem, viewKey);
      const payloadProps = propsOf(item, viewKey) ?? {};
      if (instanceDiff.isNew) {
        const edgeType = item.type?.externalId ?? "edge";
        const signature =
          item.instanceType === "edge" ? `new edge ${edgeType}` : `new node ${viewKey}`;
        if (
          item.instanceType === "edge" &&
          ctx.repairedShapeExternalIds.has(item.startNode?.externalId ?? "")
        ) {
          findings.push({
            category: "repair",
            signature,
            key,
            rule: "rule groups of a pre-1.2 asset-linked drawing",
          });
        } else if (ctx.baseline === undefined) {
          findings.push({ category: "unverified", signature, key });
        } else if (baselineItem) {
          findings.push({ category: "preexisting", signature, key });
        } else {
          findings.push({ category: "unexpected", signature, key });
        }
        continue;
      }
      if (instanceDiff.diffs.length === 0) {
        findings.push({ category: "identical", signature: "identical", key });
        continue;
      }
      for (const leaf of instanceDiff.diffs) {
        const signature = `${viewKey}:${leaf.kind}:${collapseIndices(leaf.path)}`;
        const rule = ruleForLeaf(viewKey, leaf, payloadProps, ctx.stored.get(key)?.views[viewKey]);
        if (rule) {
          findings.push({ category: rule.category, signature, key, rule: rule.rule });
        } else if (ctx.baseline === undefined) {
          findings.push({ category: "unverified", signature, key });
        } else if (
          baselineProps &&
          sameValue(getAtPath(baselineProps, leaf.path), getAtPath(payloadProps, leaf.path))
        ) {
          findings.push({ category: "preexisting", signature, key });
        } else {
          findings.push({ category: "unexpected", signature, key });
        }
      }
    }
  }
  return findings;
}

export type VersionFinding = {
  signature: string;
  key: string;
  category: "repair" | "unexpected";
  rule?: string;
};

const describeItem = (item: UpsertItem): string =>
  item.instanceType === "edge"
    ? `edge ${item.type?.externalId}`
    : `node ${item.sources?.[0]?.source.externalId}`;

/**
 * What 1.2.0 would write differently from 1.1.0 for the same stored data: items only one of them
 * writes, and properties that differ in items both write. A difference is a repair when it is
 * intended (a rule) or when 1.2.0 keeps what is stored where 1.1.0 rewrote it; it is unexpected
 * when 1.2.0 drops or changes something stored that 1.1.0 kept.
 */
export function compareToBaseline(
  items: readonly UpsertItem[],
  baseline: ReadonlyMap<string, UpsertItem>,
  ctx: ClassifyContext
): VersionFinding[] {
  const out: VersionFinding[] = [];
  const seen = new Set<string>();
  const keeps = "1.2.0 keeps what is stored where 1.1.0 wrote something else";
  for (const item of items) {
    const key = instanceKey(item);
    seen.add(key);
    const old = baseline.get(key);
    const storedInstance = ctx.stored.get(key);
    if (!old) {
      const repaired =
        item.instanceType === "edge" &&
        ctx.repairedShapeExternalIds.has(item.startNode?.externalId ?? "");
      const matchesStored =
        storedInstance !== undefined &&
        diffUpsertItem(item, ctx.stored).every(
          (d) =>
            !d.isNew &&
            d.diffs.every((leaf) =>
              ruleForLeaf(
                d.viewKey,
                leaf,
                propsOf(item, d.viewKey) ?? {},
                storedInstance.views[d.viewKey]
              )
            )
        );
      out.push({
        signature: `only in 1.2.0: ${describeItem(item)}`,
        key,
        category: repaired || matchesStored ? "repair" : "unexpected",
        ...(repaired
          ? { rule: "rule groups of a pre-1.2 asset-linked drawing" }
          : matchesStored
            ? { rule: `${keeps} (an item stored but not written by 1.1.0)` }
            : {}),
      });
      continue;
    }
    for (const source of item.sources ?? []) {
      const viewKey = `${source.source.externalId}/${source.source.version}`;
      const before = propsOf(old, viewKey) ?? {};
      const storedProps = storedInstance?.views[viewKey];
      for (const leaf of deepDiff(before, source.properties)) {
        const rule = ruleForLeaf(viewKey, leaf, source.properties, storedProps);
        const keepsStored =
          storedProps !== undefined &&
          sameValue(getAtPath(storedProps, leaf.path), getAtPath(source.properties, leaf.path));
        out.push({
          signature: `${viewKey}:${leaf.kind}:${collapseIndices(leaf.path)}`,
          key,
          category: rule || keepsStored ? "repair" : "unexpected",
          ...(rule ? { rule: rule.rule } : keepsStored ? { rule: keeps } : {}),
        });
      }
    }
  }
  const isLibraryItem = (item: UpsertItem | undefined): boolean =>
    !!item &&
    item.instanceType === "node" &&
    (item.sources ?? []).some(
      (s) =>
        /^BlueprintRule(Group|Bundle)$/.test(s.source.externalId) && s.properties.isGlobal === true
    );
  for (const [key, old] of baseline) {
    if (seen.has(key)) continue;
    const libraryMember =
      old.instanceType === "edge" &&
      old.type?.externalId === "bundle.hasRuleGroup" &&
      !!old.startNode &&
      isLibraryItem(baseline.get(instanceKey(old.startNode)));
    if (old.instanceType === "edge" && ctx.deletedEdgeKeys?.has(key)) {
      out.push({
        signature: `only in 1.1.0: ${describeItem(old)}`,
        key,
        category: "repair",
        rule: "a link the rule group's scope does not give this shape is deleted",
      });
      continue;
    }
    if (isLibraryItem(old) || libraryMember) {
      out.push({
        signature: `only in 1.1.0: ${describeItem(old)}`,
        key,
        category: "repair",
        rule: "library rule groups, bundles and members are written by the Rule Library only",
      });
      continue;
    }
    const inStored = ctx.stored.has(key);
    out.push({
      signature: `only in 1.1.0: ${describeItem(old)}`,
      key,
      category: inStored ? "unexpected" : "repair",
      ...(inStored ? {} : { rule: "1.1.0 wrote an item that is not stored; 1.2.0 does not" }),
    });
  }
  return out;
}
