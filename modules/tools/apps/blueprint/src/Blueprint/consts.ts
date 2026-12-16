import { Colors } from "@cognite/cogs.js";
import Color from "color";

/** Canonical rule fills — match RuleGroupDrawer / spreadsheet import (readable with white TS labels). */
export const CANONICAL_RULE_FILL_GREEN = "#22c55e";
export const CANONICAL_RULE_FILL_RED = "#ef4444";

/** Default width for the blueprint data/rules/alerts sidebar (fits tab labels without truncation). */
export const DEFAULT_BLUEPRINT_SIDEBAR_WIDTH = 369;

/** Default alpha for new rule fills and canvas rule overlay so tag labels stay readable. */
export const DEFAULT_RULE_FILL_ALPHA = 0.25;

/** Higher default alpha for relation rule badge fills — more visible on diagram annotations. */
export const RELATION_RULE_FILL_ALPHA = 0.65;

/**
 * Canvas alpha for legacy opaque rgb breach fills on TS tags. In-range greens are often stored
 * as rgba(..., 0.95); opaque rgb reds were being downgraded to DEFAULT_RULE_FILL_ALPHA (0.25).
 */
export const TS_LEGACY_OPAQUE_RULE_ALPHA = 0.95;

export const PRESET_COLORS = [
  new Color("#6E85FC"),
  new Color("#D46AE2"),
  new Color("#FD5190"),
  new Color("#FF8746"),
  new Color("#1AA3C1"),
  new Color("#EB9B00"),
  new Color("#C13670"),
  new Color("#078D79"),
];

export const defaultColor = Colors["yellow-5"];

export const defaultColorTransparent = Colors["yellow-5"];

export const defaultShapeSettings = {
  circle: {
    strokeWidth: 10,
    stroke: defaultColor.string(),
    fill: defaultColorTransparent.string(),
  },
  line: { strokeWidth: 10, stroke: defaultColor.string() },
  rect: {
    strokeWidth: 10,
    stroke: defaultColor.string(),
    fill: defaultColorTransparent.string(),
  },
  text: { fill: defaultColor.string(), fontSize: 32 },
};
