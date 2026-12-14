import Color from "color";

import {
  CANONICAL_RULE_FILL_GREEN,
  CANONICAL_RULE_FILL_RED,
  DEFAULT_RULE_FILL_ALPHA,
  RELATION_RULE_FILL_ALPHA,
} from "@/Blueprint/consts";

function fillHue(fill: string): number | null {
  try {
    const h = Color(fill).hue();
    return Number.isFinite(h) ? h : null;
  } catch {
    return null;
  }
}

/**
 * Map AI / picker neon semantic reds and greens to canonical palette fills.
 * Paint-time only (TS tint overlays, relation badges) — not asset tag rects.
 */
export function canonicalizeSemanticRuleFillColor(fill: string | undefined): string {
  if (!fill?.trim()) return fill ?? "";
  try {
    const parsed = Color(fill);
    const alpha = parsed.alpha();
    const h = fillHue(fill);
    if (h == null) return fill;

    let canonical: string | undefined;
    if ((h >= 0 && h <= 25) || (h >= 335 && h <= 360)) {
      canonical = CANONICAL_RULE_FILL_RED;
    } else if (h >= 60 && h <= 165) {
      canonical = CANONICAL_RULE_FILL_GREEN;
    }
    if (!canonical) return fill;
    return Color(canonical).alpha(alpha).string();
  } catch {
    return fill;
  }
}

/** Preserve configured fill alpha; only apply default alpha to opaque hex/rgb presets. */
export function normalizeNewRuleFillOpacity(fill: string | undefined): string {
  if (!fill?.trim()) return fill ?? "";
  try {
    const parsed = Color(fill);
    if (parsed.alpha() < 1) return parsed.string();
    const isOpaquePreset = fill.startsWith("#") || /^rgb\s*\(/i.test(fill.trim());
    if (isOpaquePreset) return parsed.alpha(DEFAULT_RULE_FILL_ALPHA).string();
    return parsed.string();
  } catch {
    return fill;
  }
}

/** Relation rules use a higher default alpha so badge fills read clearly on the canvas. */
export function normalizeRelationRuleFillOpacity(fill: string | undefined): string {
  if (!fill?.trim()) return fill ?? "";
  try {
    const parsed = Color(fill);
    let alpha = parsed.alpha();
    if (alpha === DEFAULT_RULE_FILL_ALPHA) {
      alpha = RELATION_RULE_FILL_ALPHA;
    } else if (alpha >= 1) {
      const isOpaquePreset = fill.startsWith("#") || /^rgb\s*\(/i.test(fill.trim());
      if (isOpaquePreset) alpha = RELATION_RULE_FILL_ALPHA;
    }
    return parsed.alpha(alpha).string();
  } catch {
    return fill;
  }
}
