import { useRuleViewKinds } from "@/Blueprint/hooks/useQuery/useRuleViewKinds";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { konvaNodeRuleKey } from "@/Blueprint/utils/rule-shape-keys";
import {
  type ShapeLink,
  buildRuleTargeting,
  deriveShapeRuleGroupsFromLinks,
  hasDerivedAssignments,
  shapeLinkFromAttrs,
} from "@/Blueprint/utils/rule-targeting";
import type { CogniteOrnate } from "@/ornate";
import type Konva from "konva";
import { type MutableRefObject, useCallback, useEffect, useRef } from "react";

/** Every linked shape on the canvas (by rule key) whose assignments are kept derived. */
export function liveShapeLinks(ornate: CogniteOrnate): Map<string, ShapeLink> {
  const out = new Map<string, ShapeLink>();
  const main = ornate.layers?.main;
  // A canvas that isn't set up yet has nothing to derive from; nothing is changed then.
  if (typeof main?.find !== "function") return out;
  const nodes = main.find((node: Konva.Node) => {
    const attrs = node.attrs as Record<string, unknown>;
    return (
      !attrs.preventSerialize &&
      Boolean(
        attrs.coreTimeseriesExternalId || attrs.coreAssetExternalId || attrs.coreFileExternalId
      )
    );
  });
  for (const node of nodes) {
    const attrs = node.attrs as Record<string, unknown>;
    if (!hasDerivedAssignments(attrs)) continue;
    const link = shapeLinkFromAttrs(attrs);
    const key = konvaNodeRuleKey(node);
    if (link && key) out.set(key, link);
  }
  return out;
}

type SetBlueprint = (
  update: (prev: BlueprintDefinition | undefined) => BlueprintDefinition | undefined
) => void;

/**
 * Keeps every linked shape's stored rule groups equal to what its scope gives it
 * (`ruleGroupsForShape`), from the live canvas: after any canvas change (links, adds, undo/redo,
 * Updates swaps) and after any change to rule groups or bundles. This is the one place assignments
 * of linked shapes are maintained; nothing else hand-edits them. It is housekeeping, never a user
 * edit, and only runs for editors (a viewer's assignments come from the load step).
 */
export function useRuleScopeMaintenance({
  ornateViewer,
  blueprint,
  setBlueprint,
  enabled,
}: {
  ornateViewer: MutableRefObject<CogniteOrnate | undefined> | undefined;
  blueprint: BlueprintDefinition | undefined;
  setBlueprint: SetBlueprint;
  enabled: boolean;
}): () => void {
  const kinds = useRuleViewKinds(blueprint?.ruleGroups);
  const kindsRef = useRef(kinds);
  kindsRef.current = kinds;
  const enabledRef = useRef(enabled);
  enabledRef.current = enabled;
  const rafRef = useRef(0);

  const run = useCallback(() => {
    const ornate = ornateViewer?.current;
    const kindsNow = kindsRef.current;
    // Classification waits for the rule views' kinds: never derive from guessed kinds.
    if (!ornate || !kindsNow || !enabledRef.current) return;
    const links = liveShapeLinks(ornate);
    setBlueprint((prev) => {
      if (!prev) return prev;
      const stored = prev.shapeRuleGroups ?? {};
      const next = deriveShapeRuleGroupsFromLinks(
        stored,
        links,
        buildRuleTargeting(prev, kindsNow)
      );
      return next === stored ? prev : { ...prev, shapeRuleGroups: next };
    });
  }, [ornateViewer, setBlueprint]);

  const schedule = useCallback(() => {
    cancelAnimationFrame(rafRef.current);
    rafRef.current = requestAnimationFrame(run);
  }, [run]);

  // Canvas changes: links, adds, deletes, undo/redo all emit SAVE_EVENT.
  const viewer = ornateViewer?.current;
  useEffect(() => {
    if (!viewer) return;
    viewer.stage.on(viewer.SAVE_EVENT, schedule);
    return () => {
      viewer.stage.off(viewer.SAVE_EVENT, schedule);
      cancelAnimationFrame(rafRef.current);
    };
  }, [viewer, schedule]);

  // Scope changes (tags, rules, bundles) and the kinds arriving.
  useEffect(() => {
    if (enabled) schedule();
  }, [enabled, kinds, blueprint?.ruleGroups, blueprint?.ruleBundles, schedule]);

  return schedule;
}
