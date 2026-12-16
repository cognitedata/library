import type { BlueprintDefinition, RuleGroup } from "@/Blueprint/typings";
import { assignRuleGroupByTarget } from "@/Blueprint/utils/assignRuleGroupByTarget";
import { ornateExportShapeRuleKey } from "@/Blueprint/utils/rule-shape-keys";
import {
  type ShapeLink,
  type ViewKinds,
  buildRuleTargeting,
  bulkApplyGroupIds,
  deriveShapeRuleGroups,
  linkedShapes,
  ruleGroupKinds,
  ruleGroupScope,
  ruleGroupsForShape,
  setRuleGroupScope,
  shapeLinkFromAttrs,
} from "@/Blueprint/utils/rule-targeting";
import { flattenOrnateExport } from "@/ornate/ornate";

/** The kinds a scope can name resources of (files have no search and no tags of their own). */
export type ScopeKind = "asset" | "timeseries";

export const SCOPE_KINDS: readonly ScopeKind[] = ["asset", "timeseries"];

/** One resource a specific scope is limited to. Kind and name are only known for display. */
export type ScopeResource = { externalId: string; kind?: ScopeKind; name?: string };

/**
 * What the "Applies to" control is editing. Scope is one list for the whole group (its tags), so
 * there is one All/Specific choice; the resources carry their kind only to be shown per kind.
 */
export type RuleGroupScopeDraft = {
  mode: "all" | "specific";
  resources: ScopeResource[];
  /**
   * Unlinked shapes (by rule key) that hold the group by an explicit assignment. They have no
   * resource to put in the tags, so they are the one thing scope does not cover. Specific only.
   */
  unlinkedShapeKeys: string[];
};

/** A shape on the canvas, as the scope editor sees it. */
export type ScopeCanvasShape = { key: string; link?: ShapeLink; name?: string };

/** How a scope change reaches the blueprint's assignments when the group is saved. */
export type RuleGroupScopeChange = {
  /**
   * The unlinked shapes that hold the group explicitly afterwards (every other unlinked shape
   * loses it). Undefined leaves unlinked shapes alone.
   */
  unlinkedShapeKeys?: string[];
  /**
   * The group became "All" (or starts as "All"). Every shape then also holds it explicitly, as
   * "All tags" always did: older app versions read those assignments, sheets included.
   */
  spreadToAll?: boolean;
};

/**
 * Library rule groups are shared by every blueprint and a blueprint save never writes them, so
 * inside a blueprint their scope is read-only for everyone; superusers change it in the Rule
 * Library.
 */
export const LIBRARY_SCOPE_REASON = "Set in the Rule Library";

export const SPECIFIC_SCOPE_EMPTY_REASON = "Pick a resource or choose All";

function asScopeKind(kind: ShapeLink["kind"] | undefined): ScopeKind | undefined {
  return kind === "asset" || kind === "timeseries" ? kind : undefined;
}

/** Kind and name of every resource the shapes are linked to (first name seen wins). */
export function resourceDetailsFromShapes(
  shapes: ReadonlyArray<ScopeCanvasShape>
): Map<string, { kind?: ScopeKind; name?: string }> {
  const out = new Map<string, { kind?: ScopeKind; name?: string }>();
  for (const shape of shapes) {
    if (!shape.link) continue;
    const current = out.get(shape.link.externalId);
    if (current?.name) continue;
    out.set(shape.link.externalId, {
      kind: current?.kind ?? asScopeKind(shape.link.kind),
      name: shape.name || current?.name,
    });
  }
  return out;
}

/** The name a linked shape shows for its resource. */
export function linkedNameFromAttrs(
  attrs: Readonly<Record<string, unknown>> | undefined,
  link: ShapeLink | undefined
): string | undefined {
  if (!attrs || !link) return undefined;
  const raw =
    link.kind === "timeseries"
      ? attrs.coreTimeseriesName
      : link.kind === "asset"
        ? attrs.coreAssetName
        : attrs.coreFileName;
  const name = raw == null ? "" : String(raw).trim();
  return name || undefined;
}

/** A shape as the scope editor sees it, from its attributes (undefined when it has no key). */
export function scopeShapeFromAttrs(
  attrs: Readonly<Record<string, unknown>> | undefined,
  fallbackKey?: string
): ScopeCanvasShape | undefined {
  const key = ornateExportShapeRuleKey(attrs as { id?: string } | undefined, fallbackKey);
  if (!key) return undefined;
  const link = shapeLinkFromAttrs(attrs);
  return { key, link, name: linkedNameFromAttrs(attrs, link) };
}

/** The shapes of an ornate export (one per key), for the scope editor without a live canvas. */
export function scopeShapesFromExport(
  ornateShapes: BlueprintDefinition["ornateShapes"] | undefined
): ScopeCanvasShape[] {
  const byKey = new Map<string, ScopeCanvasShape>();
  for (const raw of flattenOrnateExport(ornateShapes ?? [])) {
    const attrs = (raw as { attrs?: Record<string, unknown> }).attrs;
    if (attrs?.preventSerialize) continue;
    const shape = scopeShapeFromAttrs(attrs, (raw as { id?: string }).id);
    if (shape && (!byKey.has(shape.key) || shape.link)) byKey.set(shape.key, shape);
  }
  return [...byKey.values()];
}

/** The kinds the group's rules run on that a scope can name, in display order. */
export function scopeKindsOfGroup(group: Pick<RuleGroup, "rules">, kinds: ViewKinds): ScopeKind[] {
  if (!kinds || (group.rules ?? []).length === 0) return [...SCOPE_KINDS];
  const runOn = ruleGroupKinds(group, kinds);
  const out = SCOPE_KINDS.filter((kind) => runOn.has(kind));
  return out.length > 0 ? out : [...SCOPE_KINDS];
}

/** "All assets", "All time series" or "All assets and time series". */
export function allScopeLabel(kinds: ReadonlyArray<ScopeKind>): string {
  const hasAsset = kinds.includes("asset");
  const hasTs = kinds.includes("timeseries");
  if (hasAsset && !hasTs) return "All assets";
  if (hasTs && !hasAsset) return "All time series";
  return "All assets and time series";
}

/** The scope draft a saved group starts from. */
export function scopeDraftFromGroup(
  group: Pick<RuleGroup, "id" | "tags">,
  options: {
    shapes?: ReadonlyArray<ScopeCanvasShape>;
    shapeRuleGroups?: Readonly<Record<string, string[]>>;
  } = {}
): RuleGroupScopeDraft {
  const scope = ruleGroupScope(group);
  if (scope === "all") return { mode: "all", resources: [], unlinkedShapeKeys: [] };
  const shapes = options.shapes ?? [];
  const details = resourceDetailsFromShapes(shapes);
  const linkedKeys = new Set(shapes.filter((shape) => shape.link).map((shape) => shape.key));
  const unlinkedShapeKeys = Object.entries(options.shapeRuleGroups ?? {})
    .filter(([key, ids]) => !linkedKeys.has(key) && (ids ?? []).includes(group.id))
    .map(([key]) => key)
    .filter((key) => shapes.length === 0 || shapes.some((shape) => shape.key === key));
  return {
    mode: "specific",
    resources: [...scope].map((externalId) => ({ externalId, ...details.get(externalId) })),
    unlinkedShapeKeys,
  };
}

/** `draft` with the selection added: linked shapes add their resource, unlinked ones themselves. */
export function addShapesToScopeDraft(
  draft: RuleGroupScopeDraft,
  shapes: ReadonlyArray<ScopeCanvasShape>
): RuleGroupScopeDraft {
  const resources = [...draft.resources];
  const unlinked = [...draft.unlinkedShapeKeys];
  for (const shape of shapes) {
    if (shape.link) {
      if (resources.some((r) => r.externalId === shape.link?.externalId)) continue;
      resources.push({
        externalId: shape.link.externalId,
        kind: asScopeKind(shape.link.kind),
        name: shape.name,
      });
    } else if (shape.key && !unlinked.includes(shape.key)) {
      unlinked.push(shape.key);
    }
  }
  return { mode: "specific", resources, unlinkedShapeKeys: unlinked };
}

/** `draft` with `resource` added to its specific scope (picked by search). */
export function addResourceToScopeDraft(
  draft: RuleGroupScopeDraft,
  resource: ScopeResource
): RuleGroupScopeDraft {
  const externalId = resource.externalId.trim();
  if (!externalId || draft.resources.some((r) => r.externalId === externalId)) {
    return { ...draft, mode: "specific" };
  }
  return {
    ...draft,
    mode: "specific",
    resources: [...draft.resources, { ...resource, externalId }],
  };
}

/**
 * A new group's scope: the selection's resources when the selection has linked shapes, otherwise
 * every resource. A selection of only unlinked shapes cannot be a specific scope by itself (no
 * resource to put in the tags), so those shapes are kept for when a resource is added.
 */
export function newGroupScopeDraft(
  selection: ReadonlyArray<ScopeCanvasShape>
): RuleGroupScopeDraft {
  const empty: RuleGroupScopeDraft = { mode: "all", resources: [], unlinkedShapeKeys: [] };
  if (!selection.some((shape) => shape.link)) return empty;
  return addShapesToScopeDraft(empty, selection);
}

/** What the draft writes as the group's scope. */
export function scopeDraftTags(draft: RuleGroupScopeDraft): "all" | string[] {
  return draft.mode === "all" ? "all" : draft.resources.map((r) => r.externalId);
}

/** Why the draft can't be saved as it is, or undefined when it can. */
export function scopeDraftIncompleteReason(draft: RuleGroupScopeDraft): string | undefined {
  if (draft.mode === "specific" && draft.resources.length === 0) {
    return SPECIFIC_SCOPE_EMPTY_REASON;
  }
  return undefined;
}

/** `group` with the draft written as its tags. */
export function applyScopeDraftToGroup<G extends Pick<RuleGroup, "tags">>(
  group: G,
  draft: RuleGroupScopeDraft
): G {
  return setRuleGroupScope(group, scopeDraftTags(draft));
}

/**
 * The change to assignments a saved draft makes, given the scope the group had when the editor
 * opened (undefined for a new group).
 */
export function scopeChangeFromDraft(
  draft: RuleGroupScopeDraft,
  initialMode: RuleGroupScopeDraft["mode"] | undefined
): RuleGroupScopeChange {
  if (draft.mode === "all") return { spreadToAll: initialMode !== "all" };
  return { unlinkedShapeKeys: [...draft.unlinkedShapeKeys] };
}

/**
 * `shapeRuleGroups` with the unlinked shapes' explicit assignments of `groupId` set to exactly
 * `keys`. Linked shapes are left as they are: their groups come from scope.
 */
export function withExplicitUnlinkedAssignments(
  shapeRuleGroups: Readonly<Record<string, string[]>>,
  groupId: string,
  keys: ReadonlyArray<string>,
  linkedKeys: ReadonlySet<string>
): Record<string, string[]> {
  const wanted = new Set(keys.filter((key) => !linkedKeys.has(key)));
  const next: Record<string, string[]> = {};
  for (const [key, ids] of Object.entries(shapeRuleGroups)) {
    const list = ids ?? [];
    if (linkedKeys.has(key) || wanted.has(key) || !list.includes(groupId)) {
      if (list.length > 0) next[key] = [...list];
      continue;
    }
    const rest = list.filter((id) => id !== groupId);
    if (rest.length > 0) next[key] = rest;
  }
  for (const key of wanted) {
    const list = next[key] ?? [];
    if (!list.includes(groupId)) next[key] = [...list, groupId];
  }
  return next;
}

/**
 * The blueprint's shape assignments after `group` (already carrying its new tags) was saved with
 * `change`: explicit assignments of unlinked shapes as the change says, then every linked shape's
 * groups derived from scope (`deriveShapeRuleGroups`). `blueprint.ornateShapes` should be the live
 * canvas export.
 */
export function shapeRuleGroupsAfterScopeChange(
  blueprint: Pick<
    BlueprintDefinition,
    "ornateShapes" | "shapeRuleGroups" | "ruleGroups" | "ruleBundles"
  >,
  groupId: string,
  change: RuleGroupScopeChange | undefined,
  kinds: ViewKinds
): Record<string, string[]> {
  let shapeRuleGroups = blueprint.shapeRuleGroups ?? {};
  if (change?.spreadToAll) {
    shapeRuleGroups = assignRuleGroupByTarget(
      shapeRuleGroups,
      blueprint.ornateShapes,
      groupId,
      "all"
    );
  } else if (change?.unlinkedShapeKeys) {
    const linkedKeys = new Set(linkedShapes(blueprint).keys());
    shapeRuleGroups = withExplicitUnlinkedAssignments(
      shapeRuleGroups,
      groupId,
      change.unlinkedShapeKeys,
      linkedKeys
    );
  }
  // Without the views' kinds linked shapes are left to the page's scope upkeep, which waits for
  // them rather than guess.
  return kinds ? deriveShapeRuleGroups({ ...blueprint, shapeRuleGroups }, kinds) : shapeRuleGroups;
}

/**
 * The shapes (by key) `group` would apply to with `draft` as its scope: linked shapes whose kind
 * its rules run on and whose resource the scope includes (every resource for "All" or a group in a
 * bulk-apply bundle), plus the unlinked shapes the draft holds explicitly.
 */
export function shapesInScopeDraft(
  group: RuleGroup,
  draft: RuleGroupScopeDraft,
  shapes: ReadonlyArray<ScopeCanvasShape>,
  blueprint: Pick<BlueprintDefinition, "ruleBundles"> | undefined,
  kinds: ViewKinds
): string[] {
  const scoped = applyScopeDraftToGroup(group, draft);
  const targeting = buildRuleTargeting(
    { ruleGroups: [scoped], ruleBundles: blueprint?.ruleBundles ?? [] },
    kinds
  );
  const unlinked = new Set(draft.mode === "specific" ? draft.unlinkedShapeKeys : []);
  const out = new Set<string>();
  for (const shape of shapes) {
    if (shape.link) {
      if (ruleGroupsForShape(targeting, shape.link, []).includes(group.id)) out.add(shape.key);
    } else if (unlinked.has(shape.key)) {
      out.add(shape.key);
    }
  }
  return [...out];
}

/** Whether the group is in a bulk-apply bundle, which makes it apply to all whatever its tags. */
export function isInBulkApplyBundle(
  blueprint: Pick<BlueprintDefinition, "ruleBundles"> | undefined,
  groupId: string
): boolean {
  return Boolean(blueprint && bulkApplyGroupIds(blueprint).has(groupId));
}
