import type { OrnateShapeType } from "@/ornate/shapes";
import type Konva from "konva";

import {
  LINK_ELIGIBLE_SHAPE_TYPES,
  isLinkEligibleKonvaNode,
} from "./LinkControl/link-control-utils";

type SelectionControls<C> = {
  link: C;
  comments: C;
  lock: C;
  customize: C;
  more: C;
};

/** Why Link doesn't apply to a selection (no item in it can take a link). */
export const CANT_LINK_REASON = "Can't link this selection";

/**
 * The shape types in a selection, the way the selection toolbar counts them: a group counts as the
 * types of its children.
 */
export function selectionShapeTypes(nodes: readonly Konva.Node[]): OrnateShapeType[] {
  const types = new Set<OrnateShapeType>();
  for (const node of nodes) {
    if (node.attrs.type === "GROUP") {
      for (const child of (node as Konva.Group).children ?? []) {
        if (child.attrs.type) types.add(child.attrs.type as OrnateShapeType);
      }
    } else if (node.attrs.type) {
      types.add(node.attrs.type as OrnateShapeType);
    }
  }
  return [...types];
}

/** Undefined when Link applies to the selection; otherwise why not (`CANT_LINK_REASON`). */
export function linkDisabledReason(nodes: readonly Konva.Node[]): string | undefined {
  const eligible =
    selectionShapeTypes(nodes).some((type) => LINK_ELIGIBLE_SHAPE_TYPES.includes(type)) ||
    nodes.some((node) => isLinkEligibleKonvaNode(node));
  return eligible ? undefined : CANT_LINK_REASON;
}

/**
 * The floating selection toolbar's icon row: Link · Comment · Lock · Customize · More. Always all
 * five, always in this order, for every selection; a slot that doesn't apply renders disabled with
 * its reason, so nothing shifts when the selection changes. The sheet's own controls (page
 * indicator, Split) come after these.
 */
export function orderSelectionControls<C>({
  link,
  comments,
  lock,
  customize,
  more,
}: SelectionControls<C>): C[] {
  return [link, comments, lock, customize, more];
}
