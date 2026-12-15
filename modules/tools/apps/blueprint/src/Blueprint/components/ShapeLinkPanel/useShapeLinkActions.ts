import type { Link } from "@/Blueprint/Blueprint/LinkControl/types";
import { useRuleViewKinds } from "@/Blueprint/hooks/useQuery/useRuleViewKinds";
import { useUnitCatalog } from "@/Blueprint/hooks/useQuery/useUnitCatalog";
import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { activeBlueprintAtom } from "@/Blueprint/state";
import { type ManualLinkKind, linkedDrawingKind } from "@/Blueprint/utils/annotation-targets";
import { recordWithShapeRuleGroups } from "@/Blueprint/utils/canvas-history-adapter";
import { type ShapeLinkTarget, linkShapes, unlinkShapes } from "@/Blueprint/utils/shape-links";
import { useAppConfig } from "@/contexts/AppConfigContext";
import type { CogniteOrnate } from "@/ornate";
import { HISTORY_LABELS, type HistoryLabel } from "@/ornate/history/labels";
import {
  LOCKED_REASON,
  buildNodeIndex,
  isNodeFrozen,
  reportFrozenSelection,
} from "@/ornate/lock/frozen";
import type { OrnateShapeConfig } from "@/ornate/shapes";
import { resolveTimeSeriesUnitLabel } from "@/utils/cdf/unit-label";
import type { Asset, Timeseries } from "@cognite/sdk";
import type { Node as KonvaNode } from "konva/lib/Node";
import { useReducer } from "react";
import { useRecoilState } from "recoil";

/** DMS space `ResourceAutoComplete` attaches to the resource it hands back. */
const dmsSpaceOf = (resource: Asset | Timeseries): string | undefined =>
  "_dmsSpace" in resource && typeof resource._dmsSpace === "string"
    ? resource._dmsSpace
    : undefined;

/** External id of the resource `node` is linked to as `kind`, if it is. */
function linkedExternalId(node: KonvaNode, kind: ManualLinkKind): string | undefined {
  const value =
    kind === "asset" ? node.attrs.coreAssetExternalId : node.attrs.coreTimeseriesExternalId;
  return value ? String(value) : undefined;
}

export type ShapeLinkActions = {
  /** Why the selection can't be edited right now (an item in it is locked), read on every render. */
  blockedReason: string | undefined;
  /**
   * Links every node to `resource`, one undo step. Returns whether the search that picked it is done
   * (it is also done when the pick is what the shape is linked to already).
   */
  link: (kind: ManualLinkKind, resource: Asset | Timeseries) => boolean;
  /** Removes the asset or time series link of every node, one undo step. */
  unlink: () => void;
  /** Appends a web link to every node's `links`, one undo step. */
  addWebLink: (link: Link) => void;
  /** Writes the full list after one link was edited or removed, one undo step. */
  updateWebLinks: (nextLinks: Link[]) => void;
};

/**
 * Everything that changes what the selection links to, for the Inspector, the selection toolbar
 * and the card header alike: one code path, one undo step per change.
 */
export function useShapeLinkActions(
  ornate: CogniteOrnate | undefined,
  nodes: readonly KonvaNode[]
): ShapeLinkActions {
  const { config } = useAppConfig();
  const unitCatalog = useUnitCatalog();
  const [blueprint, setBlueprint] = useRecoilState(activeBlueprintAtom);
  const ruleViewKinds = useRuleViewKinds(blueprint?.ruleGroups);
  // Web link edits write node attrs only; this re-reads them when no save event comes back.
  const [, refresh] = useReducer((revision: number) => revision + 1, 0);

  const index = ornate?.layers ? buildNodeIndex(ornate) : undefined;
  const blockedReason =
    index && nodes.some((node) => isNodeFrozen(node, index)) ? LOCKED_REASON : undefined;

  const canChange = (viewer: CogniteOrnate) => {
    const index = buildNodeIndex(viewer);
    if (!nodes.some((node) => isNodeFrozen(node, index))) return true;
    reportFrozenSelection(viewer, nodes);
    return false;
  };

  /** One undo step for the canvas and the rule groups that changed with it. */
  const recordLinkChange = (
    viewer: CogniteOrnate,
    shapeRuleGroups: Record<string, string[]>,
    label: HistoryLabel
  ) => {
    if (blueprint) {
      setBlueprint({ ...blueprint, ornateShapes: viewer.export(), shapeRuleGroups });
    }
    recordWithShapeRuleGroups(shapeRuleGroups, () => viewer.emitSaveEvent({ history: label }));
  };

  const reselect = (viewer: CogniteOrnate) =>
    viewer.transformer.setSelectedNodes(nodes as KonvaNode<OrnateShapeConfig>[]);

  const link = (kind: ManualLinkKind, resource: Asset | Timeseries): boolean => {
    if (!ornate || !blueprint || !resource.externalId) return false;
    // Picking what the shape is already linked to changes nothing, so it is no undo step either.
    if (nodes.length === 1 && linkedExternalId(nodes[0], kind) === resource.externalId) {
      return true;
    }
    if (!canChange(ornate)) return false;
    const view = kind === "asset" ? "Asset" : "Time Series";
    const target: ShapeLinkTarget = {
      kind,
      externalId: resource.externalId,
      space: dmsSpaceOf(resource) || config[view]?.space || getAppSettingsFromNode()[view]?.space,
      name: resource.name || resource.externalId,
      unit: kind === "timeseries" ? resolveTimeSeriesUnitLabel(resource, unitCatalog) : undefined,
    };
    ornate.history.refreshMeta();
    const shapeRuleGroups = linkShapes(nodes, target, { ...blueprint, viewKinds: ruleViewKinds });
    recordLinkChange(ornate, shapeRuleGroups, HISTORY_LABELS.linkResource);
    // A drawing that became an annotation shows its selection wash and its card, like a box.
    if (nodes.some((node) => linkedDrawingKind(node.attrs))) reselect(ornate);
    return true;
  };

  const unlink = () => {
    if (!ornate || !blueprint || !canChange(ornate)) return;
    ornate.history.refreshMeta();
    recordLinkChange(
      ornate,
      unlinkShapes(nodes, { ...blueprint, viewKinds: ruleViewKinds }),
      HISTORY_LABELS.unlinkResource
    );
    reselect(ornate);
  };

  const addWebLink = (nextLink: Link) => {
    if (!ornate || !canChange(ornate)) return;
    for (const node of nodes) node.setAttr("links", [...(node.attrs?.links || []), nextLink]);
    refresh();
    ornate.emitSaveEvent({ history: HISTORY_LABELS.addLink });
  };

  const updateWebLinks = (nextLinks: Link[]) => {
    if (!ornate || !canChange(ornate)) return;
    const current: Link[] = nodes[0]?.attrs?.links || [];
    const removed = nextLinks.length < current.length;
    for (const node of nodes) node.setAttr("links", nextLinks.length > 0 ? nextLinks : undefined);
    refresh();
    ornate.emitSaveEvent({
      history: removed ? HISTORY_LABELS.removeLink : HISTORY_LABELS.editLink,
    });
  };

  return { blockedReason, link, unlink, addWebLink, updateWebLinks };
}
