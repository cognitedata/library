import type Konva from "konva";

/**
 * A look is a set of style attrs a shape shows on top of its saved style without replacing it:
 * saves keep writing the saved values (`SAVED_ATTRS`, see `CogniteOrnate.exportNodes`) and taking
 * the look off restores them. Rule paint works on top of a look: its base (`_originalAttrs`)
 * becomes the look.
 */

/** Runtime attr: the values a save writes instead of the live ones. */
export const SAVED_ATTRS = "_savedAttrs";
const LOOK_ATTR = "_look";
/** Rule paint's base style (see `applyRuleOutputToShape`). */
const RULE_PAINT_BASE_ATTR = "_originalAttrs";

export type ShapeLook = {
  name: string;
  /** `undefined` removes the attr while the look is on. */
  attrs: Readonly<Record<string, unknown>>;
};

export function lookNameOf(node: Konva.Node): string | undefined {
  const name = node.attrs[LOOK_ATTR];
  return typeof name === "string" ? name : undefined;
}

function writeAttr(node: Konva.Node, key: string, value: unknown): void {
  if (value === undefined) {
    node.setAttr(key, undefined);
    delete node.attrs[key];
  } else {
    node.setAttr(key, value);
  }
}

/** Put `look` on `node`, replacing another one. Returns false when it already wears it. */
export function applyLook(node: Konva.Node, look: ShapeLook): boolean {
  if (lookNameOf(node) === look.name) return false;
  removeLook(node);
  const original = node.attrs[RULE_PAINT_BASE_ATTR] as Record<string, unknown> | undefined;
  const saved: Record<string, unknown> = {};
  for (const key of Object.keys(look.attrs)) {
    saved[key] = original && key in original ? original[key] : node.attrs[key];
  }
  node.attrs[SAVED_ATTRS] = saved;
  node.attrs[LOOK_ATTR] = look.name;
  for (const [key, value] of Object.entries(look.attrs)) writeAttr(node, key, value);
  if (original) {
    const base: Record<string, unknown> = { ...original };
    for (const key of Object.keys(original)) {
      if (key in look.attrs) base[key] = look.attrs[key];
    }
    node.attrs[RULE_PAINT_BASE_ATTR] = base;
  }
  return true;
}

/** Take the look off `node`, back to its saved values. Returns false when it wears none. */
export function removeLook(node: Konva.Node): boolean {
  const saved = node.attrs[SAVED_ATTRS] as Record<string, unknown> | undefined;
  if (!saved) return false;
  delete node.attrs[SAVED_ATTRS];
  delete node.attrs[LOOK_ATTR];
  // Rule paint on the look goes with it; rules capture their base again if they paint later.
  delete node.attrs[RULE_PAINT_BASE_ATTR];
  for (const [key, value] of Object.entries(saved)) writeAttr(node, key, value);
  return true;
}

/**
 * The attrs a save writes for a node wearing a look: its saved values instead of the look (and of
 * rule paint on top of it), without runtime (`_`) attrs. Other attrs are written as they are.
 */
export function attrsWithoutLook(attrs: Record<string, unknown>): Record<string, unknown> {
  const saved = attrs[SAVED_ATTRS] as Record<string, unknown> | undefined;
  if (!saved) return attrs;
  const out: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(attrs)) {
    if (!key.startsWith("_") && key !== "expression") out[key] = value;
  }
  for (const [key, value] of Object.entries(saved)) {
    if (value === undefined) delete out[key];
    else out[key] = Array.isArray(value) ? [...value] : value;
  }
  return out;
}
