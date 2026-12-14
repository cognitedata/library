import { linkedDrawingKind } from "@/Blueprint/utils/annotation-targets";
import type Konva from "konva";
import { DEFAULT_TEXT_FRAME, savedFrameValue } from "../shapes/text/text-frame";

import { HISTORY_LABELS } from "../history/labels";
import { buildNodeIndex, partitionFrozen } from "../lock/frozen";
import type { CogniteOrnate } from "../ornate";
import type { ToolNodeStyle, ToolType } from "../tools/types";
import { bakeTextScale, effectiveFontSize } from "../utils/text-resize";
import { isUserHidden } from "../visibility";

/**
 * Style edits made in the style bar. They update the default style for the next drawing and, when
 * the current selection is a compatible shape, the selected shapes too (one undo step).
 */

/** Shapes that share the same style properties. Path and Line are both `LINE` shapes. */
export type StyleFamily = "shape" | "line" | "text";

type StyleProp = keyof ToolNodeStyle;

export const FAMILY_PROPS: Record<StyleFamily, readonly StyleProp[]> = {
  shape: ["fill", "stroke", "strokeWidth"],
  line: ["stroke", "strokeWidth"],
  text: ["fill", "fontSize", "textBackground", "textBorder", "textBorderWidth"],
};

/** Asset / time series / file tags: their colours belong to rules and annotation styling. */
const DATA_LINK_ATTRS = [
  "coreAssetExternalId",
  "coreTimeseriesExternalId",
  "coreFileExternalId",
  "parentAssetShapeId",
] as const;

export function isDataLinked(node: Konva.Node): boolean {
  return DATA_LINK_ATTRS.some((attr) => {
    const v = node.attrs[attr];
    return v !== undefined && v !== null && v !== "";
  });
}

export function styleFamilyOfNode(node: Konva.Node): StyleFamily | null {
  if (node.attrs.type === "TEXT" && linkedDrawingKind(node.attrs)) return "text";
  if (node.attrs.userGenerated !== true || isDataLinked(node)) return null;
  switch (node.attrs.type) {
    case "RECT":
    case "CIRCLE":
      return "shape";
    case "LINE":
      return "line";
    case "TEXT":
      return "text";
    default:
      return null;
  }
}

export function styleFamilyOfTool(tool: ToolType): StyleFamily | null {
  switch (tool) {
    case "RECT":
    case "CIRCLE":
      return "shape";
    case "LINE":
    case "PATH":
      return "line";
    case "TEXT":
      return "text";
    default:
      return null;
  }
}

/** The family of a selection, or null if it is empty, mixed or contains unstyleable shapes. */
export function styleFamilyOfSelection(nodes: readonly Konva.Node[]): StyleFamily | null {
  const visible = nodes.filter((n) => !isUserHidden(n));
  if (visible.length === 0) return null;
  const first = styleFamilyOfNode(visible[0]);
  if (!first) return null;
  return visible.every((n) => styleFamilyOfNode(n) === first) ? first : null;
}

/** The style bar's values for a family, read from a shape (rule overrides are looked through). */
export function readNodeStyle(node: Konva.Node, family: StyleFamily): ToolNodeStyle {
  const original = (node.attrs._originalAttrs ?? {}) as Record<string, unknown>;
  const pick = (prop: StyleProp) =>
    (prop in original ? original[prop] : node.attrs[prop]) as string | number | undefined;
  const out: ToolNodeStyle =
    family === "text"
      ? { ...DEFAULT_TEXT_FRAME, fill: "black", fontSize: String(effectiveFontSize(node)) }
      : {};
  if (family === "text" && linkedDrawingKind(node.attrs) === "timeseries") {
    return { fontSize: String(effectiveFontSize(node)) };
  }
  for (const prop of FAMILY_PROPS[family]) {
    if (prop === "fontSize") {
      // The size it shows at: older text may still carry a resize scale.
      if (node.attrs.fontSize !== undefined) out.fontSize = String(effectiveFontSize(node));
    } else if (prop === "strokeWidth" || prop === "textBorderWidth") {
      const v = pick(prop);
      if (typeof v === "number") out[prop] = v;
    } else {
      const v = pick(prop);
      if (typeof v === "string") out[prop] = v;
    }
  }
  return out;
}

/** Only the properties that actually differ from `prev`. */
export function diffStyle(prev: ToolNodeStyle, next: ToolNodeStyle): ToolNodeStyle {
  const patch: ToolNodeStyle = {};
  for (const key of Object.keys(next) as StyleProp[]) {
    if (next[key] !== undefined && next[key] !== prev[key]) {
      (patch as Record<string, unknown>)[key] = next[key];
    }
  }
  return patch;
}

/**
 * Writes `patch` to the selected shapes it applies to and records one "Change style" undo step.
 * Locked/frozen shapes and view-only canvases are left alone. Returns how many shapes changed.
 */
export function applyStyleToNodes(
  ornate: Pick<
    CogniteOrnate,
    "layers" | "readOnly" | "emitSaveEvent" | "updateDefaultStyleAttribute"
  > &
    Partial<Pick<CogniteOrnate, "transformer">>,
  nodes: readonly Konva.Node[],
  patch: ToolNodeStyle
): number {
  if (ornate.readOnly) return 0;
  if (Object.keys(patch).length === 0) return 0;

  const candidates = nodes.filter((n) => !isUserHidden(n) && styleFamilyOfNode(n) !== null);
  if (candidates.length === 0) return 0;
  const { movable } = partitionFrozen(candidates, buildNodeIndex(ornate));

  let changed = 0;
  const layers = new Set<Konva.Layer>();
  for (const node of movable) {
    const family = styleFamilyOfNode(node);
    if (!family) continue;
    const allowed = FAMILY_PROPS[family];
    let touched = false;
    const original = node.attrs._originalAttrs as Record<string, unknown> | undefined;

    for (const prop of Object.keys(patch) as StyleProp[]) {
      if (!allowed.includes(prop)) continue;
      if (
        family === "text" &&
        linkedDrawingKind(node.attrs) === "timeseries" &&
        prop !== "fontSize"
      )
        continue;
      const raw = patch[prop];
      if (raw === undefined) continue;
      const value = prop === "fontSize" ? Number(raw) : savedFrameValue(prop, raw);
      if (prop === "fontSize" && !Number.isFinite(value)) continue;
      // A new size replaces any leftover resize scale, so the number is what you see.
      if (prop === "fontSize") bakeTextScale(node);
      if (node.attrs[prop] !== value) {
        node.setAttr(prop, value);
        touched = true;
      }
      // A rule is painting this shape: keep the user's choice as the base the rule restores to.
      if (original && prop !== "fontSize" && original[prop] !== value) {
        original[prop] = value;
        touched = true;
      }
    }

    if (!touched) continue;
    changed += 1;
    if (patch.fill !== undefined || patch.stroke !== undefined) {
      const base = original ?? node.attrs;
      ornate.updateDefaultStyleAttribute(node.id(), {
        fill: base.fill as string | undefined,
        stroke: base.stroke as string | undefined,
      });
    }
    const layer = node.getLayer();
    if (layer) layers.add(layer);
  }

  if (changed > 0) {
    ornate.transformer?.forceUpdate?.();
    for (const layer of layers) layer.batchDraw();
    ornate.emitSaveEvent({ history: HISTORY_LABELS.style });
  }
  return changed;
}
