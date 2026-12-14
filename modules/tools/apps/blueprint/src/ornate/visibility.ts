import type Konva from "konva";

/**
 * Runtime-only "hidden by the user" flag (Show/hide menu).
 *
 * It is kept off `attrs` on purpose: attrs are exported and saved, and viewport culling toggles
 * Konva's own `visible` all the time, so neither can tell "user hid this" from "scrolled out of
 * view". Hidden shapes are not targetable: marquee, select-all, nudge and arrange skip them.
 */
const userHidden = new WeakSet<Konva.Node>();

export function isUserHidden(node: Konva.Node): boolean {
  return userHidden.has(node);
}

/** Hide or show a node on behalf of the user (Show/hide menu). */
export function setUserHidden(node: Konva.Node, hidden: boolean): void {
  if (hidden) {
    userHidden.add(node);
    if (node.visible()) node.visible(false);
  } else {
    userHidden.delete(node);
    if (!node.visible()) node.visible(true);
  }
}
