import {
  type ShapeLinkOverride,
  dispatchRuleEvalStageHydrated,
  linkOverrideFromAttrs,
} from "@/Blueprint/Blueprint/useRuleGroupEvaluation.lib";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { syncLinkedShapeLook } from "@/Blueprint/utils/annotation-canvas";
import {
  ASSET_LINK_ATTRS,
  MANUAL_LINK_ATTR,
  type ManualLinkKind,
  TIMESERIES_LINK_ATTRS,
  isLinkableDrawing,
  linkedDrawingKind,
} from "@/Blueprint/utils/annotation-targets";
import { konvaNodeRuleKey } from "@/Blueprint/utils/rule-shape-keys";
import {
  type RuleTargeting,
  type ViewKinds,
  buildRuleTargeting,
  hasDerivedAssignments,
  ruleGroupsForShape,
  shapeLinkFromAttrs,
} from "@/Blueprint/utils/rule-targeting";
import { TAG_HIDE_UNIT_ATTR } from "@/Blueprint/utils/tag-unit";
import { type UnitCatalog, resolveUnitLabel } from "@/utils/cdf/unit-label";
import type Konva from "konva";

/** The resource a shape is linked to from the Inspector. */
export type ShapeLinkTarget = {
  kind: ManualLinkKind;
  externalId: string;
  space?: string;
  name?: string;
  /** Time series only. */
  unit?: string;
  /** Time series only: Units catalog reference, resolved with `unitCatalog`. */
  unitExternalId?: string;
  unitCatalog?: UnitCatalog;
};

type ShapeRuleGroups = Record<string, string[]>;

type RuleGroupSource = Pick<
  BlueprintDefinition,
  "ruleGroups" | "ruleBundles" | "shapeRuleGroups"
> & {
  /** Kinds of the rule views (`useRuleViewKinds`); without them a view's kind goes by its name. */
  viewKinds?: ViewKinds;
};

const hasValue = (value: unknown) => value != null && String(value).trim() !== "";

/**
 * Links `node` can get: drawings either kind (a linked drawing is re-linked), other shapes (text,
 * images) an asset. Documents and shapes linked some other way (chips, diagram boxes) get none.
 */
export function linkKindsOf(node: Konva.Node): ManualLinkKind[] {
  const attrs = node.attrs;
  if (attrs.type === "FILE_URL") return [];
  if (linkedDrawingKind(attrs)) return ["asset", "timeseries"];
  if (hasValue(attrs.coreAssetExternalId) || hasValue(attrs.coreTimeseriesExternalId)) return [];
  return isLinkableDrawing(attrs) ? ["asset", "timeseries"] : ["asset"];
}

/** Keys a shape's rule groups can be stored under (older data used the Konva id). */
function ruleGroupKeysOf(node: Konva.Node): string[] {
  return [...new Set([konvaNodeRuleKey(node), String(node.id())])].filter(Boolean);
}

function writeAttrs(node: Konva.Node, attrs: Record<string, unknown>): void {
  for (const [key, value] of Object.entries(attrs)) {
    node.setAttr(key, value);
    if (value === undefined) delete node.attrs[key];
  }
}

const cleared = (keys: readonly string[]): Record<string, undefined> =>
  Object.fromEntries(keys.map((key) => [key, undefined]));

function writeLinkAttrs(node: Konva.Node, target: ShapeLinkTarget): void {
  const name = target.name || target.externalId;
  if (target.kind === "timeseries") {
    writeAttrs(node, {
      ...cleared(ASSET_LINK_ATTRS),
      coreTimeseriesExternalId: target.externalId,
      coreTimeseriesSpace: target.space,
      coreTimeseriesName: name,
      coreTimeseriesUnit: resolveUnitLabel(target, target.unitCatalog) ?? "",
      [MANUAL_LINK_ATTR]: "timeseries",
    });
    return;
  }
  const asset = {
    coreAssetExternalId: target.externalId,
    coreAssetSpace: target.space,
    coreAssetName: name,
  };
  if (isLinkableDrawing(node.attrs)) {
    writeAttrs(node, {
      ...cleared(TIMESERIES_LINK_ATTRS),
      ...asset,
      [MANUAL_LINK_ATTR]: "asset",
    });
  } else {
    // Images and the like keep linking the way they always have. Text keeps what the user wrote.
    writeAttrs(node, node.attrs.type === "TEXT" ? asset : { ...asset, text: name });
  }
}

/**
 * `shapeRuleGroups` with `node`'s entry set to what its link gives it now: the groups whose scope
 * includes its resource (`ruleGroupsForShape`, the same rule as evaluation), or nothing once it is
 * unlinked. Older entries under the Konva id are dropped.
 */
function withLinkRuleGroups(
  shapeRuleGroups: ShapeRuleGroups,
  node: Konva.Node,
  targeting: RuleTargeting
): ShapeRuleGroups {
  let next = shapeRuleGroups;
  for (const key of ruleGroupKeysOf(node)) {
    if (!(key in next)) continue;
    if (next === shapeRuleGroups) next = { ...shapeRuleGroups };
    delete next[key];
  }
  const link = shapeLinkFromAttrs(node.attrs);
  if (!link || !hasDerivedAssignments(node.attrs)) return next;
  const ids = ruleGroupsForShape(targeting, link, []);
  return ids.length > 0 ? { ...next, [konvaNodeRuleKey(node)]: ids } : next;
}

/**
 * Rule evaluation paints (or un-paints) the shapes right away, with no other edit. The caller
 * stores the returned `shapeRuleGroups` after this, but evaluation can trail that by a render, so
 * the event carries each shape's groups after the link.
 */
function requestRulePaint(nodes: readonly Konva.Node[], shapeRuleGroups: ShapeRuleGroups): void {
  if (nodes.length === 0) return;
  const linkChanges: Record<string, ShapeLinkOverride> = {};
  const ruleGroupsByShape: Record<string, string[]> = {};
  for (const node of nodes) {
    const key = konvaNodeRuleKey(node);
    linkChanges[key] = linkOverrideFromAttrs(node.attrs);
    ruleGroupsByShape[key] = shapeRuleGroups[key] ?? [];
  }
  dispatchRuleEvalStageHydrated(Object.keys(linkChanges), linkChanges, ruleGroupsByShape);
}

/**
 * Link `nodes` to an asset or a time series, one link per shape. Drawings turn into annotations
 * and get the linked look; other shapes get the asset attrs only. Each shape's rule groups become
 * the groups whose scope includes its new resource. Returns `shapeRuleGroups` after the link.
 */
export function linkShapes(
  nodes: readonly Konva.Node[],
  target: ShapeLinkTarget,
  blueprint: RuleGroupSource
): ShapeRuleGroups {
  let next = blueprint.shapeRuleGroups ?? {};
  const targeting = buildRuleTargeting(blueprint, blueprint.viewKinds);
  const changed: Konva.Node[] = [];
  for (const node of nodes) {
    if (!linkKindsOf(node).includes(target.kind)) continue;
    writeLinkAttrs(node, target);
    syncLinkedShapeLook(node);
    next = withLinkRuleGroups(next, node, targeting);
    node.getLayer()?.batchDraw();
    changed.push(node);
  }
  requestRulePaint(changed, next);
  return next;
}

/**
 * Remove the links of `nodes`. Drawings return to their saved style; other shapes (diagram boxes,
 * chips, text) lose the link attrs. Each loses the rule groups its link gave it. Returns
 * `shapeRuleGroups` after the unlink.
 */
export function unlinkShapes(
  nodes: readonly Konva.Node[],
  blueprint: RuleGroupSource
): ShapeRuleGroups {
  let next = blueprint.shapeRuleGroups ?? {};
  const targeting = buildRuleTargeting(blueprint, blueprint.viewKinds);
  const changed: Konva.Node[] = [];
  for (const node of nodes) {
    // A shape with no link keeps its stored groups: they are the only ones it has (a bulk unlink
    // of a mixed selection used to wipe them).
    if (!shapeLinkFromAttrs(node.attrs)) continue;
    changed.push(node);
    if (linkedDrawingKind(node.attrs)) {
      writeAttrs(node, cleared([...ASSET_LINK_ATTRS, ...TIMESERIES_LINK_ATTRS, MANUAL_LINK_ATTR]));
    } else {
      for (const key of [
        ...ASSET_LINK_ATTRS,
        ...TIMESERIES_LINK_ATTRS,
        TAG_HIDE_UNIT_ATTR,
        "parentAssetShapeId",
        ...(node.attrs.type === "TEXT" ? [] : ["text"]),
      ]) {
        node.setAttr(key, undefined);
      }
    }
    syncLinkedShapeLook(node);
    next = withLinkRuleGroups(next, node, targeting);
    node.getLayer()?.batchDraw();
  }
  requestRulePaint(changed, next);
  return next;
}
