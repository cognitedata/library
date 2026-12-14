import { Colors } from "@cognite/cogs.js";
import chroma from "chroma-js";
import Color from "color";

import type { StyleFamily } from "../actions/style";
import { DEFAULT_TEXT_FRAME } from "../shapes/text/text-frame";
import type { ToolNodeStyle } from "../tools/types";

export const defaultColor = Colors["yellow-5"];

/** Default text color for canvas text boxes (shape fill default is yellow). */
export const defaultTextColor = Colors.black.rgb().string();

/**
 * Get default fill color with reduced opacity for better text visibility
 */
export const getDefaultFillWithOpacity = () => defaultColor.alpha(0.4).rgb().string();

/**
 * The style each drawing family starts with. Shapes, lines and text each keep their own, so
 * changing the text colour never leaks into the next rectangle.
 */
export const getDefaultToolStyles = (): Record<StyleFamily, ToolNodeStyle> => ({
  shape: {
    fill: getDefaultFillWithOpacity(),
    stroke: defaultColor.rgb().string(),
    strokeWidth: 12,
  },
  line: { stroke: defaultColor.rgb().string(), strokeWidth: 12 },
  text: { ...DEFAULT_TEXT_FRAME, fill: defaultTextColor, fontSize: "18" },
});

/** Map shape-default fill to readable text color; preserve explicit user picks. */
export const resolveTextFillColor = (fill?: string): string => {
  if (!fill || fill === getDefaultFillWithOpacity() || fill === defaultColor.rgb().string()) {
    return defaultTextColor;
  }
  return fill;
};

export const PRESET_COLORS = [
  defaultColor,
  Colors["midorange-5"],
  Colors["pink-5"],
  Colors["purple-5"],
  Colors.black,
  Colors["midblue-5"],
  Colors["lightblue-5"],
  Colors["green-5"],
  Colors["greyscale-grey6"],
  Colors["red-5"],
  Colors["green-3"],
  Colors["midblue-3"],
];

// Colors.white is a legacy token, not white; derive a real one in the same colour model as the presets.
export const WHITE = Colors.black.lightness(100).rgb();

/**
 * The swatches every colour menu shows (shape and text styles, rule colours, tag colours), as a
 * 4 x 4 grid: neutrals light to dark, then by hue. It holds every colour the menus offered before,
 * plus white and light grey. Rule and tag colours are still assigned automatically from
 * PRESET_COLORS in `@/Blueprint/consts`, and those are all in this list.
 */
export const SWATCH_COLORS: typeof PRESET_COLORS = [
  WHITE,
  Color("#D4D4D4"),
  Colors["greyscale-grey6"],
  Colors.black,
  Colors["red-5"],
  Colors["midorange-5"],
  Color("#EB9B00"),
  defaultColor,
  Colors["green-3"],
  Colors["green-5"],
  Colors["lightblue-5"],
  Colors["midblue-5"],
  Colors["midblue-3"],
  Colors["purple-5"],
  Colors["pink-5"],
  Color("#C13670"),
];

/** Too pale for a white checkmark to show (WCAG 3:1 for graphics against white). */
export const isLightColor = (color: { hex: () => string }): boolean =>
  chroma.contrast(color.hex(), WHITE.hex()) < 3;

/**
 * Parse any stored colour without throwing. Shapes can carry "transparent", "", "none" or other
 * values chroma does not know (annotation rects are saved with fill "transparent"), and a throw
 * while rendering the style bar would take the whole canvas down.
 */
export function toChroma(color: string | null | undefined): chroma.Color {
  const value = typeof color === "string" ? color.trim().toLowerCase() : "";
  const fallback = chroma(defaultColor.hex());
  if (value === "" || value === "none" || value === "transparent") return fallback.alpha(0);
  return chroma.valid(value) ? chroma(value) : fallback;
}
