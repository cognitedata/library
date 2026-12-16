/**
 * Compares a save with the confirmed state of the last load or save (the dirty-check baseline)
 * and works out what an upsert alone cannot do: delete instances the save no longer produces and
 * clear (`null`) properties it no longer writes. Upserts merge (`replace: false`), so without this
 * a removed assignment, bundle member or binding, or a cleared field, came back on the next load.
 *
 * Only instances the blueprint owns are ever deleted (see `blueprintOwnedDeletePredicate`), and
 * only when they are in the baseline: what another user added since the load is never touched.
 */

import type { ViewReference } from "@/utils/cdf";
import type { CogniteClient } from "@cognite/sdk";

type UpsertItem = NonNullable<Parameters<CogniteClient["instances"]["upsert"]>[0]["items"]>[number];

type Ref = { space: string; externalId: string };

/** A baseline entry, parsed back from its dirty-check serialization. */
export type BaselineItem = {
  instanceType?: "node" | "edge";
  space?: string;
  externalId?: string;
  type?: Ref;
  startNode?: Ref;
  endNode?: Ref;
  sources?: Array<{ source?: Ref & { version?: string }; properties?: Record<string, unknown> }>;
  /** Read by a load but not produced by the builder (legacy ids): only ever a delete candidate. */
  loadedOnly?: boolean;
};

export type ReconcileDelete = { instanceType: "node" | "edge"; space: string; externalId: string };

/** Property names per view source key (`space/externalId/version`) to write as `null`. */
export type ReconcileClears = Map<string, Record<string, string[]>>;

/**
 * Properties a save never clears: written once, by other paths, or excluded from the baseline;
 * and the shape sizes Konva's `toObject` leaves out when they equal its default (`strokeWidth` 2,
 * `width`/`height` 0). An export without them still means "the default", never "removed": clearing
 * them wrote `strokeWidth: null` on nearly every shape of blueprints that stored a 2.
 */
export const NEVER_CLEARED_PROPERTIES: ReadonlySet<string> = new Set([
  "createdBy",
  "isArchived",
  "lastOpened",
  "zIndex",
  "strokeWidth",
  "width",
  "height",
]);

export function viewSourceKey(view: { space?: string; externalId?: string; version?: string }) {
  return `${view.space}/${view.externalId}/${view.version}`;
}

/** Baseline value for an instance a load read that the builder does not produce under that id. */
export function loadedOnlyBaselineEntry(item: Omit<BaselineItem, "loadedOnly">): string {
  return JSON.stringify({ ...item, loadedOnly: true });
}

export function parseBaselineItem(serialized: string): BaselineItem | undefined {
  try {
    const parsed: unknown = JSON.parse(serialized);
    return parsed && typeof parsed === "object" ? (parsed as BaselineItem) : undefined;
  } catch {
    return undefined;
  }
}

function sameRef(a: Ref | undefined, b: { space: string; externalId: string }): boolean {
  return !!a && a.space === b.space && a.externalId === b.externalId;
}

/**
 * Deletes: baseline keys the save no longer produces and `canDelete` allows.
 * Clears: properties of an item in both that the baseline has and the save no longer writes.
 */
export function planSaveReconcile(params: {
  baseline: ReadonlyMap<string, string>;
  current: readonly UpsertItem[];
  itemKey: (item: UpsertItem) => string;
  canDelete: (item: BaselineItem) => boolean;
  /** True when `item` serializes exactly as its baseline entry: nothing to clear, no parse needed. */
  isUnchanged?: (item: UpsertItem, serialized: string) => boolean;
}): { deletes: ReconcileDelete[]; clears: ReconcileClears } {
  const { baseline, current, itemKey, canDelete, isUnchanged } = params;
  const currentByKey = new Map<string, UpsertItem>();
  for (const item of current) currentByKey.set(itemKey(item), item);

  const deletes: ReconcileDelete[] = [];
  const clears: ReconcileClears = new Map();
  for (const [key, serialized] of baseline) {
    const now = currentByKey.get(key);
    if (now && isUnchanged?.(now, serialized)) continue;
    const before = parseBaselineItem(serialized);
    if (!before) continue;
    if (!now) {
      if (before.instanceType && before.space && before.externalId && canDelete(before)) {
        deletes.push({
          instanceType: before.instanceType,
          space: before.space,
          externalId: before.externalId,
        });
      }
      continue;
    }
    if (before.loadedOnly || now.instanceType !== "node" || !before.sources) continue;
    const nowSources = (now as { sources?: BaselineItem["sources"] }).sources ?? [];
    const cleared: Record<string, string[]> = {};
    for (const beforeSource of before.sources) {
      if (!beforeSource.source) continue;
      const sourceKey = viewSourceKey(beforeSource.source);
      const nowSource = nowSources.find((s) => s.source && viewSourceKey(s.source) === sourceKey);
      // A source the save no longer writes at all is left alone: other versions may own it.
      if (!nowSource) continue;
      const nowProps = nowSource.properties ?? {};
      const names = Object.keys(beforeSource.properties ?? {}).filter(
        (name) =>
          !NEVER_CLEARED_PROPERTIES.has(name) &&
          beforeSource.properties?.[name] !== null &&
          (!Object.hasOwn(nowProps, name) || nowProps[name] === undefined)
      );
      if (names.length > 0) cleared[sourceKey] = names;
    }
    if (Object.keys(cleared).length > 0) clears.set(key, cleared);
  }
  return { deletes, clears };
}

/** A copy of `item` that also writes `null` for the cleared properties. */
export function withNullClears(item: UpsertItem, cleared: Record<string, string[]>): UpsertItem {
  if (item.instanceType !== "node" || !item.sources) return item;
  return {
    ...item,
    sources: item.sources.map((s) => {
      const names = cleared[viewSourceKey(s.source as Ref & { version?: string })];
      if (!names?.length) return s;
      const properties = { ...(s.properties as Record<string, unknown>) };
      for (const name of names) properties[name] = null;
      return { ...s, properties: properties as typeof s.properties };
    }),
  } as UpsertItem;
}

/**
 * The blueprint-owned instances a save may delete:
 * - shape.hasRuleGroup edges that start at one of this blueprint's shapes that the save writes
 *   (edges of removed shapes go with the shape; a shape missing from the export keeps its edges);
 * - bundle.hasRuleGroup edges of this blueprint's own (not library) bundles that it still has;
 * - this blueprint's rule group and bundle configs;
 * - bindings and typed outputs of this blueprint's own (not library) rules.
 * Edges and configs that touch a protected shape or group are never deleted.
 */
export function blueprintOwnedDeletePredicate(ctx: {
  blueprintId: string;
  localRuleIds: ReadonlySet<string>;
  localOutputIds: ReadonlySet<string>;
  localBundleIds: ReadonlySet<string>;
  savedShapeExternalIds: ReadonlySet<string>;
  protectedShapeExternalIds: ReadonlySet<string>;
  protectedGroupIds: ReadonlySet<string>;
  shapeHasRuleGroupEdge: Ref;
  bundleHasRuleGroupEdge: Ref;
  ruleGroupConfigView: ViewReference;
  ruleBundleConfigView: ViewReference;
  ruleBindingView: ViewReference;
  ruleOutputView: ViewReference;
}): (item: BaselineItem) => boolean {
  const sourceProps = (item: BaselineItem, view: ViewReference) =>
    item.sources?.find((s) => s.source && viewSourceKey(s.source) === viewSourceKey(view))
      ?.properties;
  const refId = (value: unknown): string | undefined =>
    value && typeof value === "object"
      ? ((value as { externalId?: unknown }).externalId as string | undefined)
      : undefined;

  return (item) => {
    if (item.instanceType === "edge") {
      const start = item.startNode?.externalId;
      const end = item.endNode?.externalId;
      if (!start || !end || ctx.protectedGroupIds.has(end)) return false;
      if (sameRef(item.type, ctx.shapeHasRuleGroupEdge)) {
        return ctx.savedShapeExternalIds.has(start) && !ctx.protectedShapeExternalIds.has(start);
      }
      if (sameRef(item.type, ctx.bundleHasRuleGroupEdge)) {
        return ctx.localBundleIds.has(start);
      }
      return false;
    }
    const groupConfig = sourceProps(item, ctx.ruleGroupConfigView);
    if (groupConfig) {
      const group = refId(groupConfig.ruleGroup);
      return (
        refId(groupConfig.blueprint) === ctx.blueprintId &&
        !!group &&
        !ctx.protectedGroupIds.has(group)
      );
    }
    const bundleConfig = sourceProps(item, ctx.ruleBundleConfigView);
    if (bundleConfig) return refId(bundleConfig.blueprint) === ctx.blueprintId;
    const binding = sourceProps(item, ctx.ruleBindingView);
    if (binding) {
      const rule = refId(binding.rule);
      return !!rule && ctx.localRuleIds.has(rule);
    }
    if (sourceProps(item, ctx.ruleOutputView)) {
      return !!item.externalId && ctx.localOutputIds.has(item.externalId);
    }
    return false;
  };
}
