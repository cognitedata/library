import type { BlueprintDefinition, Rule, RuleGroup, RuleOutput } from "@/Blueprint/typings";
import { isAssetLinkedDrawing, isDiagramAnnotationBox } from "@/Blueprint/utils/annotation-targets";
import { normalizeRuleBundle } from "@/Blueprint/utils/normalize-rule-bundle";
import { ornateExportShapeRuleKey } from "@/Blueprint/utils/rule-shape-keys";
import { flattenOrnateExport } from "@/ornate/ornate";
import { isBindingForResource } from "@/utils/cdf/data-sources/catalog";
import type { ResourceKind } from "@/utils/cdf/data-sources/view-kind";

/** Kind of every view rules bind to (a loaded catalog's `bindingViewKinds`). */
export type ViewKinds = ReadonlyMap<string, ResourceKind | undefined> | undefined;

/** What a shape is linked to, for deciding which rule groups apply to it. */
export type ShapeLink = { kind: ResourceKind; externalId: string };

const ALL_KINDS: readonly ResourceKind[] = ["asset", "timeseries", "file"];

function text(value: unknown): string {
  return value == null ? "" : String(value).trim();
}

/**
 * The link a shape's attributes describe. A shape with a time series is a time series shape (chips
 * and drawings linked to one), else one with an asset is an asset shape, else one linked to a file
 * node is a file shape. Sheets (only a `fileReference`) are containers, not linked shapes.
 */
export function shapeLinkFromAttrs(
  attrs: Readonly<Record<string, unknown>> | undefined
): ShapeLink | undefined {
  if (!attrs) return undefined;
  const ts = text(attrs.coreTimeseriesExternalId);
  if (ts) return { kind: "timeseries", externalId: ts };
  const asset = text(attrs.coreAssetExternalId);
  if (asset) return { kind: "asset", externalId: asset };
  const file = text(attrs.coreFileExternalId);
  if (file) return { kind: "file", externalId: file };
  return undefined;
}

/**
 * The kinds of shape a rule runs on: every kind all its scalar bindings read from. A rule with only
 * relation bindings runs on assets (relations hang off assets). A rule with no bindings runs on
 * nothing it could read, so on every kind (it has no values and never fires).
 */
export function ruleKinds(
  rule: Pick<Rule<RuleOutput>, "propertyBinding">,
  kinds: ViewKinds
): Set<ResourceKind> {
  const bindings = rule.propertyBinding ?? [];
  const scalar = bindings.filter((b) => b.relationType !== "reverse_direct");
  if (scalar.length === 0) {
    return new Set<ResourceKind>(bindings.length > 0 ? ["asset"] : ALL_KINDS);
  }
  return new Set(
    ALL_KINDS.filter((kind) => scalar.every((b) => isBindingForResource(b, kind, kinds)))
  );
}

/** Whether `rule` runs on shapes of `kind`. */
export function ruleRunsOnKind(
  rule: Pick<Rule<RuleOutput>, "propertyBinding">,
  kind: ResourceKind,
  kinds: ViewKinds
): boolean {
  return ruleKinds(rule, kinds).has(kind);
}

/** The kinds of shape any rule of `group` runs on. */
export function ruleGroupKinds(
  group: Pick<RuleGroup, "rules">,
  kinds: ViewKinds
): Set<ResourceKind> {
  const out = new Set<ResourceKind>();
  for (const rule of group.rules ?? []) for (const kind of ruleKinds(rule, kinds)) out.add(kind);
  return out;
}

/** The rules of `group` that run on shapes of `kind`. */
export function rulesForKind<R extends Pick<Rule<RuleOutput>, "propertyBinding">>(
  group: { rules?: R[] },
  kind: ResourceKind,
  kinds: ViewKinds
): R[] {
  return (group.rules ?? []).filter((rule) => ruleRunsOnKind(rule, kind, kinds));
}

/** A group's scope: the resources it is limited to, or every resource ("all"). */
export type RuleGroupScope = "all" | ReadonlySet<string>;

/** A group's scope as tags say it: "all" (no tags) or the resources it is limited to. */
export function ruleGroupScope(group: Pick<RuleGroup, "tags">): RuleGroupScope {
  const tags = (group.tags ?? []).map((tag) => tag.trim()).filter(Boolean);
  return tags.length === 0 ? "all" : new Set(tags);
}

/**
 * The one way scope is written: "all" clears the tags, a list of resources (externalIds) becomes
 * the tags, sorted and de-duplicated. An empty list means "all". Every creation path (drawer, rule
 * group modal, AI create, agent assign, Populate, import) goes through this.
 */
export function setRuleGroupScope<G extends Pick<RuleGroup, "tags">>(
  group: G,
  scope: "all" | ReadonlyArray<string>
): G {
  const tags =
    scope === "all" ? [] : [...new Set(scope.map((id) => id.trim()).filter(Boolean))].sort();
  return { ...group, tags };
}

/** `group` with `externalId` added to its specific scope (a group scoped to "all" stays "all"). */
export function addToRuleGroupScope<G extends Pick<RuleGroup, "tags">>(
  group: G,
  externalIds: ReadonlyArray<string>
): G {
  const scope = ruleGroupScope(group);
  if (scope === "all") return group;
  return setRuleGroupScope(group, [...scope, ...externalIds]);
}

/**
 * `group` without `externalId` in its scope. Removing the last resource would make the group apply
 * everywhere, so that returns undefined: the caller says so instead of widening the scope.
 */
export function removeFromRuleGroupScope<G extends Pick<RuleGroup, "tags">>(
  group: G,
  externalId: string
): G | undefined {
  const scope = ruleGroupScope(group);
  if (scope === "all") return undefined;
  const rest = [...scope].filter((id) => id !== externalId.trim());
  if (rest.length === 0) return undefined;
  return setRuleGroupScope(group, rest);
}

/** Rule groups and bundles, precomputed once per pass. */
export type RuleTargeting = {
  groups: ReadonlyArray<RuleGroup>;
  kindsByGroup: ReadonlyMap<string, Set<ResourceKind>>;
  scopeByGroup: ReadonlyMap<string, RuleGroupScope>;
};

/** The group ids in bulk-apply bundles (whatever their on/off state: scope isn't on/off state). */
export function bulkApplyGroupIds(
  blueprint: Pick<BlueprintDefinition, "ruleBundles">
): Set<string> {
  const out = new Set<string>();
  for (const raw of blueprint.ruleBundles ?? []) {
    const bundle = normalizeRuleBundle(raw);
    if (!bundle.bulkApply) continue;
    for (const id of bundle.ruleGroupIds ?? []) out.add(id);
  }
  return out;
}

/**
 * The scope of every group: its tags, or every resource when it has none or is in a bulk-apply
 * bundle. Tags are the only scope a linked shape's groups come from.
 */
export function buildRuleTargeting(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "ruleBundles">,
  kinds: ViewKinds
): RuleTargeting {
  const groups = blueprint.ruleGroups ?? [];
  const bulk = bulkApplyGroupIds(blueprint);
  const kindsByGroup = new Map<string, Set<ResourceKind>>();
  const scopeByGroup = new Map<string, RuleGroupScope>();
  for (const group of groups) {
    kindsByGroup.set(group.id, ruleGroupKinds(group, kinds));
    scopeByGroup.set(group.id, bulk.has(group.id) ? "all" : ruleGroupScope(group));
  }
  return { groups, kindsByGroup, scopeByGroup };
}

/**
 * The rule groups that apply to one shape, in rule-group order.
 * - A linked shape gets every group with a rule for its kind whose scope includes its resource
 *   (an untagged or bulk-apply group includes every resource, also shapes added later).
 * - An unlinked shape gets its stored assignments (`storedIds`), the only scope it can have.
 */
export function ruleGroupsForShape(
  targeting: RuleTargeting,
  link: ShapeLink | undefined,
  storedIds: ReadonlyArray<string>
): string[] {
  if (!link) {
    const known = new Set(targeting.groups.map((group) => group.id));
    return [...new Set(storedIds)].filter((id) => known.has(id));
  }
  const out: string[] = [];
  for (const group of targeting.groups) {
    if (!targeting.kindsByGroup.get(group.id)?.has(link.kind)) continue;
    const scope = targeting.scopeByGroup.get(group.id);
    if (scope === "all" || scope?.has(link.externalId)) out.push(group.id);
  }
  return out;
}

/**
 * Whether a shape's assignments are kept derived (and saved). Diagram annotation boxes are not:
 * they are re-created from CDF on load and inherit their groups, and are never saved as
 * assignments.
 */
export function hasDerivedAssignments(
  attrs: Readonly<Record<string, unknown>> | undefined
): boolean {
  if (!attrs) return false;
  const shapeAttrs = attrs as Parameters<typeof isDiagramAnnotationBox>[0];
  return !(isDiagramAnnotationBox(shapeAttrs) && !isAssetLinkedDrawing(shapeAttrs));
}

/** Every linked shape in the blueprint (by rule key) with its link. */
export function linkedShapes(
  blueprint: Pick<BlueprintDefinition, "ornateShapes">,
  include?: (attrs: Readonly<Record<string, unknown>> | undefined) => boolean
): Map<string, ShapeLink> {
  const out = new Map<string, ShapeLink>();
  for (const raw of flattenOrnateExport(blueprint.ornateShapes)) {
    const attrs = raw.attrs as Record<string, unknown> | undefined;
    if (include && !include(attrs)) continue;
    const key = ornateExportShapeRuleKey(
      attrs as Parameters<typeof ornateExportShapeRuleKey>[0],
      (raw as { id?: string }).id
    );
    const link = shapeLinkFromAttrs(attrs);
    if (key && link) out.set(key, link);
  }
  return out;
}

/**
 * `stored` with every linked shape's entry (`links`) replaced by the groups that apply to it
 * (`ruleGroupsForShape`); unlinked shapes keep theirs. Returns `stored` itself when nothing differs.
 */
export function deriveShapeRuleGroupsFromLinks(
  stored: Readonly<Record<string, string[]>>,
  links: ReadonlyMap<string, ShapeLink>,
  targeting: RuleTargeting
): Record<string, string[]> {
  let next: Record<string, string[]> | undefined;
  for (const [key, link] of links) {
    const derived = ruleGroupsForShape(targeting, link, []);
    const current = stored[key] ?? [];
    if (derived.length === current.length && derived.every((id, i) => current[i] === id)) continue;
    next ??= { ...stored };
    if (derived.length === 0) delete next[key];
    else next[key] = derived;
  }
  return next ?? (stored as Record<string, string[]>);
}

/**
 * `shapeRuleGroups` with every linked shape's entry replaced by the groups that apply to it. This is
 * what assignments are saved as, so older app versions, which read the stored assignments, see the
 * same groups. Diagram annotation boxes are left out: they are re-created on load and
 * inherit their groups, and are never saved as assignments. Returns the input object itself when
 * nothing differs.
 */
export function deriveShapeRuleGroups(
  blueprint: Pick<
    BlueprintDefinition,
    "ornateShapes" | "shapeRuleGroups" | "ruleGroups" | "ruleBundles"
  >,
  kinds: ViewKinds
): Record<string, string[]> {
  const links = linkedShapes(blueprint, hasDerivedAssignments);
  return deriveShapeRuleGroupsFromLinks(
    blueprint.shapeRuleGroups ?? {},
    links,
    buildRuleTargeting(blueprint, kinds)
  );
}

/**
 * Scope as it is kept in memory: lost tags recovered (`repairRuleGroupTags`), then every linked
 * shape's assignments derived from the scope. Runs on load, before anything reads assignments.
 * Returns the same objects when nothing changed.
 */
export function applyRuleScope<
  B extends Pick<
    BlueprintDefinition,
    "ornateShapes" | "shapeRuleGroups" | "ruleGroups" | "ruleBundles"
  >,
>(
  blueprint: B,
  kinds: ViewKinds
): { ruleGroups: B["ruleGroups"]; shapeRuleGroups: Record<string, string[]>; repaired: string[] } {
  const repaired = repairRuleGroupTags(blueprint, kinds);
  const ruleGroups = withRepairedTags(blueprint.ruleGroups ?? [], repaired);
  const shapeRuleGroups = deriveShapeRuleGroups({ ...blueprint, ruleGroups }, kinds);
  return {
    ruleGroups: repaired.size > 0 ? ruleGroups : blueprint.ruleGroups,
    shapeRuleGroups,
    repaired: [...repaired.keys()],
  };
}

/**
 * Tags lost before tags were saved, recovered from the stored assignments. A group qualifies when
 * it has no tags, isn't in a bulk-apply bundle, and every shape it is stored on is a linked shape
 * (no sheet, no unlinked shape: "All" groups are always stored on those). It gets the tags of those
 * shapes' resources when they are one resource, or, for groups whose rules don't already run on
 * every asset (time series and relation groups were only ever scoped by their assignments), when
 * they are several. Returns the repaired groups by id; empty when nothing qualifies.
 */
export function repairRuleGroupTags(
  blueprint: Pick<
    BlueprintDefinition,
    "ornateShapes" | "shapeRuleGroups" | "ruleGroups" | "ruleBundles"
  >,
  kinds: ViewKinds
): Map<string, string[]> {
  const repaired = new Map<string, string[]>();
  const bulk = bulkApplyGroupIds(blueprint);
  const links = linkedShapes(blueprint);
  const storedOn = new Map<string, string[]>();
  for (const [key, ids] of Object.entries(blueprint.shapeRuleGroups ?? {})) {
    for (const id of ids ?? []) {
      const keys = storedOn.get(id) ?? [];
      keys.push(key);
      storedOn.set(id, keys);
    }
  }
  for (const group of blueprint.ruleGroups ?? []) {
    if ((group.tags ?? []).some((tag) => tag.trim()) || bulk.has(group.id)) continue;
    const keys = storedOn.get(group.id) ?? [];
    if (keys.length === 0) continue;
    const resources = new Set<string>();
    let allLinked = true;
    for (const key of keys) {
      const link = links.get(key);
      if (!link) {
        allLinked = false;
        break;
      }
      resources.add(link.externalId);
    }
    if (!allLinked || resources.size === 0) continue;
    const spreadsOverAssets = (group.rules ?? []).some(
      (rule) =>
        (rule.propertyBinding ?? []).some((b) => b.relationType !== "reverse_direct") &&
        ruleRunsOnKind(rule, "asset", kinds)
    );
    if (resources.size > 1 && spreadsOverAssets) continue;
    repaired.set(group.id, [...resources].sort());
  }
  return repaired;
}

/** `ruleGroups` with the repaired tags applied (the input itself when there are none). */
export function withRepairedTags<G extends Pick<RuleGroup, "id" | "tags">>(
  ruleGroups: G[],
  repaired: ReadonlyMap<string, string[]>
): G[] {
  if (repaired.size === 0) return ruleGroups;
  return ruleGroups.map((group) =>
    repaired.has(group.id) ? { ...group, tags: repaired.get(group.id) } : group
  );
}
