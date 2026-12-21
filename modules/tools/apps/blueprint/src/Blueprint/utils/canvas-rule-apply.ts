import { canonicalizeSemanticRuleFillColor } from "@/Blueprint/agent/ruleFillOpacity";
import {
  DEFAULT_RULE_FILL_ALPHA,
  RELATION_RULE_FILL_ALPHA,
  TS_LEGACY_OPAQUE_RULE_ALPHA,
} from "@/Blueprint/consts";
import {
  ANNOTATION_DEFAULT_FILL,
  fillWithoutSelectionWash,
  isStrokeOnlyDrawing,
  selectionWashFor,
} from "@/Blueprint/utils/annotation-targets";
import { placeDecorationAboveHost, stackingNodeOf } from "@/ornate/arrange/arrange";
import { DIAGRAM_ANNOTATION_SELECTED_ATTR } from "@/ornate/runtime-attrs";
import { lookNameOf } from "@/ornate/utils/shape-look";
import Color from "color";
import Konva from "konva";

/**
 * Rule attrs merged onto Konva shapes during canvas apply.
 *
 * Relation rule fills are stripped at eval time and painted on badge overlays only.
 * Diagram annotation rects must still receive fill from non-relation rules (asset property rules).
 */
export function canvasKonvaPaintRulesForShape(
  _shape: Konva.Node,
  normalizedRules: Array<Record<string, unknown>>
): Array<Record<string, unknown>> {
  return normalizedRules;
}

/** Konva fill for canvas rule paint. Preserves user-configured alpha from the rule output.
 * Opaque hex/rgb fills without alpha get DEFAULT_RULE_FILL_ALPHA for new-preset defaults.
 */
export function applyRuleFillForCanvas(fill: string | undefined): string | undefined {
  if (fill == null || fill === "" || fill === "transparent") return fill;
  try {
    const parsed = Color(fill);
    const inputAlpha = parsed.alpha();
    if (inputAlpha < 1) {
      return parsed.string();
    }
    const isOpaquePreset =
      fill.startsWith("#") || /^rgb\s*\(/i.test(fill.trim()) || /^rgba\s*\(/i.test(fill.trim());
    return isOpaquePreset ? parsed.alpha(DEFAULT_RULE_FILL_ALPHA).string() : parsed.string();
  } catch {
    return fill;
  }
}

/** Konva stroke for a rule color on a line (it has no inside to fill): the color, fully opaque. */
export function applyRuleStrokeForCanvas(fill: string | undefined): string | undefined {
  if (fill == null || fill === "" || fill === "transparent") return fill;
  try {
    return Color(fill).alpha(1).string();
  } catch {
    return fill;
  }
}

/** Konva fill for relation rule badges — uses RELATION_RULE_FILL_ALPHA and upgrades legacy 0.25 defaults. */
export function applyRelationFillForCanvas(fill: string | undefined): string | undefined {
  if (fill == null || fill === "" || fill === "transparent") return fill;
  const canonicalFill = canonicalizeSemanticRuleFillColor(fill);
  try {
    const parsed = Color(canonicalFill);
    let alpha = parsed.alpha();
    if (alpha === DEFAULT_RULE_FILL_ALPHA) {
      alpha = RELATION_RULE_FILL_ALPHA;
    } else if (alpha >= 1) {
      const isOpaquePreset =
        canonicalFill.startsWith("#") ||
        /^rgb\s*\(/i.test(canonicalFill.trim()) ||
        /^rgba\s*\(/i.test(canonicalFill.trim());
      if (isOpaquePreset) alpha = RELATION_RULE_FILL_ALPHA;
    }
    return parsed.alpha(alpha).string();
  } catch {
    return canonicalFill;
  }
}

import { TS_RULE_TINT_ID_PREFIX } from "./ephemeral-canvas-shapes";

export { TS_RULE_TINT_ID_PREFIX };

export function tsRuleTintOverlayId(shapeKey: string): string {
  return `${TS_RULE_TINT_ID_PREFIX}${shapeKey}`;
}

function tsRuleTintGeometryFromShape(shape: Konva.Node): {
  x: number;
  y: number;
  width: number;
  height: number;
} {
  const layer = shape.getLayer();
  if (layer) {
    const r = shape.getClientRect({ relativeTo: layer, skipShadow: true });
    return { x: r.x, y: r.y, width: r.width, height: r.height };
  }
  const scaleX = (shape as Konva.Shape).scaleX?.() ?? 1;
  const scaleY = (shape as Konva.Shape).scaleY?.() ?? 1;
  return {
    x: shape.x(),
    y: shape.y(),
    width: shape.width() * scaleX,
    height: shape.height() * scaleY,
  };
}

/** The tint follows its host's outline: chips and rectangles get a rect, circles an ellipse, lines a line. */
type TsRuleTintKind = "Rect" | "Ellipse" | "Line";

function tsRuleTintKindOf(shape: Konva.Node): TsRuleTintKind {
  if (isStrokeOnlyDrawing(shape.attrs)) return "Line";
  return shape.getClassName() === "Circle" ? "Ellipse" : "Rect";
}

function tsRuleTintGeometry(shape: Konva.Node, kind: TsRuleTintKind): Record<string, unknown> {
  const layer = shape.getLayer();
  if (kind === "Line" && layer) {
    const { x, y, rotation, scaleX, scaleY, skewX, skewY } = shape
      .getAbsoluteTransform(layer)
      .decompose();
    const line = shape as Konva.Line;
    return {
      points: [...line.points()],
      x,
      y,
      rotation,
      scaleX,
      scaleY,
      skewX,
      skewY,
      strokeWidth: line.strokeWidth(),
      strokeScaleEnabled: line.strokeScaleEnabled(),
      lineCap: line.lineCap(),
      lineJoin: line.lineJoin(),
    };
  }
  const rect = tsRuleTintGeometryFromShape(shape);
  if (kind === "Ellipse") {
    return {
      x: rect.x + rect.width / 2,
      y: rect.y + rect.height / 2,
      radiusX: rect.width / 2,
      radiusY: rect.height / 2,
    };
  }
  return rect;
}

function createTsRuleTint(kind: TsRuleTintKind, config: Konva.ShapeConfig): Konva.Shape {
  if (kind === "Line") return new Konva.Line(config);
  if (kind === "Ellipse") return new Konva.Ellipse({ ...config, radiusX: 0, radiusY: 0 });
  return new Konva.Rect(config);
}

/** Reposition an existing TS rule tint sibling to match the base tag rect (geometry only). */
export function repositionTsRuleTintOverlay(shape: Konva.Node, shapeKey: string): boolean {
  const layer = shape.getLayer();
  if (!layer) return false;

  const tint = layer.findOne(`#${tsRuleTintOverlayId(shapeKey)}`);
  if (!tint) return false;

  tint.setAttrs(tsRuleTintGeometry(shape, tsRuleTintKindOf(shape)));
  return true;
}

/** Konva attrs for TS rule tint — preserves configured rgba alpha; legacy opaque rgb → band alpha. */
export function applyTsRuleTintKonvaAttrs(ruleFill: string | undefined): {
  fill?: string;
  opacity?: number;
} {
  if (!ruleFill) return {};
  const canonicalFill = canonicalizeSemanticRuleFillColor(ruleFill);
  try {
    Color(canonicalFill).alpha();
  } catch {
    return applyRuleFillKonvaAttrs(canonicalFill, { decomposeAlpha: true });
  }

  const normalized = applyRuleFillForCanvas(canonicalFill);
  if (normalized == null || normalized === "" || normalized === "transparent") {
    return { fill: normalized };
  }

  try {
    const parsed = Color(normalized);
    const [r, g, b] = parsed.rgb().array();
    let alpha = parsed.alpha();
    // AI / scalar paths pre-normalize opaque fills to DEFAULT_RULE_FILL_ALPHA (0.25).
    // TS tint overlays need band alpha so tags read solid green/red (mirror relation badge bump).
    if (alpha === DEFAULT_RULE_FILL_ALPHA) {
      alpha = TS_LEGACY_OPAQUE_RULE_ALPHA;
    }
    return { fill: `rgb(${r}, ${g}, ${b})`, opacity: alpha };
  } catch {
    return applyRuleFillKonvaAttrs(canonicalFill, { decomposeAlpha: true });
  }
}

/**
 * Semi-transparent rule color on a sibling rect. When a rule fires the base TS bar
 * is set transparent so the tint reads as green/red (not black-green). Value labels
 * are separate Konva text nodes and stay fully opaque above the tint.
 */
export function syncTsRuleTintOverlay(
  shape: Konva.Node,
  shapeKey: string,
  ruleFill: string | undefined
): Konva.Layer | null {
  const layer = shape.getLayer();
  if (!layer) return null;

  const tintId = tsRuleTintOverlayId(shapeKey);
  const kind = tsRuleTintKindOf(shape);
  let tint = layer.findOne(`#${tintId}`) as Konva.Shape | undefined;

  const tintFill =
    ruleFill != null && ruleFill !== "" && ruleFill !== "transparent"
      ? applyRuleFillForCanvas(ruleFill)
      : undefined;

  if (!tintFill || tintFill === "transparent" || (tint && tint.getClassName() !== kind)) {
    tint?.destroy();
    tint = undefined;
  }
  if (!tintFill || tintFill === "transparent") {
    return layer;
  }

  if (!tint) {
    tint = createTsRuleTint(kind, {
      id: tintId,
      listening: false,
      preventSerialize: true,
      // Decoration: always sits directly above its host (see ornate/arrange).
      decorationOf: shape.id(),
      decorationRank: 0,
      name: "ts-rule-tint",
    });
    layer.add(tint);
  }

  const tintAttrs = applyTsRuleTintKonvaAttrs(ruleFill);
  const geometry = tsRuleTintGeometry(shape, kind);
  tint.setAttrs(
    kind === "Line"
      ? { ...geometry, stroke: tintAttrs.fill, opacity: tintAttrs.opacity ?? 1 }
      : { ...geometry, fill: tintAttrs.fill, opacity: tintAttrs.opacity ?? 1, strokeWidth: 0 }
  );

  placeDecorationAboveHost(tint, stackingNodeOf(shape, layer));

  return layer;
}

/** Runtime attr: the outline a time-series shape wears while its rule tint covers it. */
const TINT_HIDDEN_STROKE_ATTR = "_tsTintHiddenStroke";

/**
 * While a rule tint shows on a linked shape, the look's dark outline would shine through the tint,
 * so the base shape draws none. Only shapes wearing a look: their save writes the saved outline
 * (`_savedAttrs`), so the hidden outline never reaches an export.
 */
export function hideLinkedOutlineForTint(shape: Konva.Node): void {
  if (!lookNameOf(shape)) return;
  if (shape.attrs[TINT_HIDDEN_STROKE_ATTR] === undefined) {
    // `null` stands for "no stroke attr".
    shape.attrs[TINT_HIDDEN_STROKE_ATTR] = shape.attrs.stroke ?? null;
  }
  if (shape.attrs.stroke !== "transparent") shape.setAttr("stroke", "transparent");
}

/** The outline a shape is meant to show (not the transparent one it wears under a rule tint). */
export function outlineIgnoringTint(shape: Konva.Node): unknown {
  const hidden = shape.attrs[TINT_HIDDEN_STROKE_ATTR];
  if (hidden === undefined) return shape.attrs.stroke;
  return hidden ?? undefined;
}

/** A rule tint covers the shape (see `paintTsShapeUnderRuleTint`). */
export function isUnderRuleTint(shape: Konva.Node): boolean {
  return shape.attrs[TINT_HIDDEN_STROKE_ATTR] !== undefined;
}

/** Give a linked shape its outline back once no rule tint covers it. */
export function restoreLinkedOutlineAfterTint(shape: Konva.Node): void {
  const hidden = shape.attrs[TINT_HIDDEN_STROKE_ATTR];
  if (hidden === undefined) return;
  delete shape.attrs[TINT_HIDDEN_STROKE_ATTR];
  // A look put on or taken off meanwhile already wrote the outline it wants.
  if (shape.attrs.stroke !== "transparent") return;
  if (hidden === null) {
    shape.setAttr("stroke", undefined);
  } else {
    shape.setAttr("stroke", hidden);
  }
}

/**
 * The base shape under a rule tint of a time-series shape (see `syncTsRuleTintOverlay`). While the
 * tint shows, the base shape is transparent and draws no outline; without a tint it gets its fill,
 * opacity and outline back.
 */
export function paintTsShapeUnderRuleTint(shape: Konva.Node, hasRuleTint: boolean): void {
  if (!shape.attrs._originalAttrs) {
    shape.attrs._originalAttrs = {
      fill: fillWithoutSelectionWash(shape),
      stroke: outlineIgnoringTint(shape),
      strokeWidth: shape.attrs.strokeWidth,
      opacity: 1,
    };
  }
  const original = shape.attrs._originalAttrs as { fill?: string; opacity?: number };
  if (hasRuleTint) {
    shape.setAttrs({ fill: "transparent", opacity: 1 });
    hideLinkedOutlineForTint(shape);
    return;
  }
  // A selected shape keeps its selection wash (its link's colour) when a paint pass gives its own
  // fill back.
  const keepsWash =
    shape.attrs[DIAGRAM_ANNOTATION_SELECTED_ATTR] === true &&
    (original.fill == null || original.fill === "" || original.fill === ANNOTATION_DEFAULT_FILL);
  shape.setAttrs({
    fill: (keepsWash ? selectionWashFor(shape.attrs) : undefined) ?? original.fill,
    opacity: original.opacity ?? 1,
  });
  restoreLinkedOutlineAfterTint(shape);
}

/** TS tag rects: Konva composites node `opacity` more reliably than rgba embedded in `fill`. */
export function applyRuleFillKonvaAttrs(
  fill: string | undefined,
  options?: { decomposeAlpha?: boolean }
): { fill?: string; opacity?: number } {
  const normalized = applyRuleFillForCanvas(fill);
  if (normalized == null || normalized === "" || normalized === "transparent") {
    return { fill: normalized };
  }
  if (!options?.decomposeAlpha) {
    return { fill: normalized };
  }
  try {
    const parsed = Color(normalized);
    const [r, g, b] = parsed.rgb().array();
    return { fill: `rgb(${r}, ${g}, ${b})`, opacity: parsed.alpha() };
  } catch {
    return { fill: normalized };
  }
}
