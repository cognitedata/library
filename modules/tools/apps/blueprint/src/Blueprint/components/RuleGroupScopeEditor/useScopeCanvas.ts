import { collectBlueprintLinkUsage } from "@/Blueprint/Inspector/link-usage";
import type { ResourceUsage } from "@/Blueprint/ResourceAutoComplete";
import { useBlueprintContext } from "@/Blueprint/providers/BlueprintContextProvider";
import { activeBlueprintAnnotationLabelsAtom } from "@/Blueprint/state";
import { konvaNodeRuleKey } from "@/Blueprint/utils/rule-shape-keys";
import type { CogniteOrnate } from "@/ornate";
import type { OrnateShapeConfig } from "@/ornate/shapes";
import { selectedShapesAtom } from "@/ornate/state";
import type Konva from "konva";
import type { Node as KonvaNode } from "konva/lib/Node";
import { useCallback, useMemo } from "react";
import { useRecoilValue } from "recoil";

import { type ScopeCanvasShape, type ScopeKind, scopeShapeFromAttrs } from "./scope-draft";

/** What the scope editor needs from the canvas. Absent where there is no canvas (Rule Library). */
export type ScopeCanvas = {
  /** Every shape on the canvas, one per rule key. */
  shapes: ScopeCanvasShape[];
  /** The shapes selected on the canvas. */
  selection: ScopeCanvasShape[];
  /** Selects those shapes on the canvas. */
  showShapes: (keys: ReadonlyArray<string>) => void;
  /** Where resources of a kind are already used, for the search's "On blueprint" hints. */
  usage: (kind: ScopeKind) => ResourceUsage | undefined;
};

function scopeShapeOfNode(node: Konva.Node): ScopeCanvasShape | undefined {
  const shape = scopeShapeFromAttrs(node.attrs as Record<string, unknown>, konvaNodeRuleKey(node));
  return shape ? { ...shape, key: konvaNodeRuleKey(node) } : undefined;
}

/** Every shape on the canvas (one per rule key; a linked node wins over an unlinked one). */
function liveScopeNodes(
  ornate: CogniteOrnate
): Map<string, { shape: ScopeCanvasShape; node: Konva.Node }> {
  const out = new Map<string, { shape: ScopeCanvasShape; node: Konva.Node }>();
  const nodes = ornate.layers.main.find((node: Konva.Node) => {
    const attrs = node.attrs as Record<string, unknown>;
    return !attrs.preventSerialize && Boolean(attrs.id);
  });
  for (const node of nodes) {
    const shape = scopeShapeOfNode(node);
    if (!shape) continue;
    const current = out.get(shape.key);
    if (!current || (!current.shape.link && shape.link)) out.set(shape.key, { shape, node });
  }
  return out;
}

/**
 * The live canvas for the scope editor: read once when the editor opens (the modal over the canvas
 * keeps both the shapes and the selection still while it is open).
 */
export function useScopeCanvas(): ScopeCanvas | undefined {
  const { ornateViewer } = useBlueprintContext();
  // A viewer that is still being built (or torn down) has no layers yet: treat it as no canvas.
  const current = ornateViewer?.current;
  const viewer = current?.layers?.main && current.transformer ? current : undefined;
  const atomNodes = useRecoilValue(selectedShapesAtom);
  const annotationLabels = useRecoilValue(activeBlueprintAnnotationLabelsAtom);

  const index = useMemo(() => (viewer ? liveScopeNodes(viewer) : undefined), [viewer]);

  const selection = useMemo(() => {
    if (!viewer) return [];
    const nodes: Konva.Node[] = atomNodes.length > 0 ? atomNodes : viewer.transformer.nodes();
    const out: ScopeCanvasShape[] = [];
    for (const node of nodes) {
      const shape = scopeShapeOfNode(node);
      if (shape && !out.some((s) => s.key === shape.key)) out.push(shape);
    }
    return out;
  }, [viewer, atomNodes]);

  const showShapes = useCallback(
    (keys: ReadonlyArray<string>) => {
      if (!viewer || !index) return;
      const nodes = keys
        .map((key) => index.get(key)?.node)
        .filter((node): node is Konva.Node => Boolean(node));
      viewer.transformer.setSelectedNodes(nodes as KonvaNode<OrnateShapeConfig>[]);
    },
    [viewer, index]
  );

  const usageByKind = useMemo(() => {
    if (!viewer) return undefined;
    const cache = new Map<ScopeKind, ResourceUsage>();
    return (kind: ScopeKind) => {
      let usage = cache.get(kind);
      if (!usage) {
        usage = collectBlueprintLinkUsage(viewer, kind, annotationLabels);
        cache.set(kind, usage);
      }
      return usage;
    };
  }, [viewer, annotationLabels]);

  return useMemo(() => {
    if (!viewer || !index || !usageByKind) return undefined;
    return {
      shapes: [...index.values()].map((entry) => entry.shape),
      selection,
      showShapes,
      usage: usageByKind,
    };
  }, [viewer, index, selection, showShapes, usageByKind]);
}
