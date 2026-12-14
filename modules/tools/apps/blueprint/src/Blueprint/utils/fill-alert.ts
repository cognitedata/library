import chroma from "chroma-js";

/** Red vs orange hue band for UI styling only (not agent vocabulary). */
export type AlertFillTier = "red" | "orange";

const fillHueCache = new Map<string, number | null>();

function fillHue(fill: string): number | null {
  if (fillHueCache.has(fill)) {
    return fillHueCache.get(fill)!;
  }
  try {
    const [h] = chroma(fill).hsl();
    const hue = Number.isFinite(h) ? h : null;
    fillHueCache.set(fill, hue);
    return hue;
  } catch {
    fillHueCache.set(fill, null);
    return null;
  }
}

/**
 * True when a rule output fill is in the red/orange hue bands used for sidebar alerts
 * and exceedance detection.
 */
export function isAlertingFill(fill: string | undefined): boolean {
  return alertFillTier(fill) != null;
}

/** Hue-only red (0–25, 335–360) vs orange (26–55); null when not alerting. */
export function alertFillTier(fill: string | undefined): AlertFillTier | null {
  if (!fill) return null;
  const h = fillHue(fill);
  if (h == null) return null;
  if ((h >= 0 && h <= 25) || (h >= 335 && h <= 360)) return "red";
  if (h > 25 && h <= 55) return "orange";
  return null;
}

/** Maps fill tier to legacy sidebar severity keys used only for CSS class selection. */
export function alertFillTierToSidebarSeverity(tier: AlertFillTier): "high risk" | "medium risk" {
  return tier === "red" ? "high risk" : "medium risk";
}
