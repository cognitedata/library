import { PRESET_COLORS as BLUEPRINT_PRESET_COLORS } from "@/Blueprint/consts";
import { Colors } from "@cognite/cogs.js";
import chroma from "chroma-js";
import { describe, expect, it } from "vitest";

import {
  PRESET_COLORS,
  SWATCH_COLORS,
  WHITE,
  defaultColor,
  defaultTextColor,
  getDefaultFillWithOpacity,
  isLightColor,
  resolveTextFillColor,
  toChroma,
} from "./colors";

describe("ornate/utils/colors", () => {
  it("exposes default fill and text colors", () => {
    expect(defaultColor.rgb().string()).toBe(Colors["yellow-5"].rgb().string());
    expect(defaultTextColor).toBe(Colors.black.rgb().string());
    expect(getDefaultFillWithOpacity()).toBe(defaultColor.alpha(0.4).rgb().string());
  });

  it("maps default shape fill to readable text color", () => {
    expect(resolveTextFillColor(undefined)).toBe(defaultTextColor);
    expect(resolveTextFillColor(getDefaultFillWithOpacity())).toBe(defaultTextColor);
    expect(resolveTextFillColor(defaultColor.rgb().string())).toBe(defaultTextColor);
  });

  it("preserves explicit user fill colors", () => {
    expect(resolveTextFillColor("#ff00ff")).toBe("#ff00ff");
  });

  it("includes a palette of preset colors", () => {
    expect(PRESET_COLORS.length).toBeGreaterThan(5);
    expect(PRESET_COLORS).toContain(defaultColor);
  });

  it("exposes unique preset swatches including red", () => {
    const hexes = PRESET_COLORS.map((c) => c.hex().toLowerCase());
    expect(new Set(hexes).size).toBe(hexes.length);
    expect(hexes).toContain("#ef4444");
  });
});

describe("SWATCH_COLORS", () => {
  const hexes = SWATCH_COLORS.map((c) => c.hex().toLowerCase());

  it("is a full 4 x 4 grid of distinct colours", () => {
    expect(hexes).toHaveLength(16);
    expect(new Set(hexes).size).toBe(16);
  });

  it("starts with the neutrals side by side, light to dark", () => {
    expect(hexes.slice(0, 4)).toEqual(["#ffffff", "#d4d4d4", "#a0a0a0", "#1a1a1a"]);
  });

  it("holds every colour both menus offered before (style presets and rule and tag colours)", () => {
    for (const preset of [...PRESET_COLORS, ...BLUEPRINT_PRESET_COLORS]) {
      expect(hexes).toContain(preset.hex().toLowerCase());
    }
    expect(PRESET_COLORS.map((c) => c.hex().toLowerCase())).not.toContain("#ffffff");
  });

  it("has no near-duplicate swatches", () => {
    for (const [i, a] of hexes.entries()) {
      for (const b of hexes.slice(i + 1)) expect(chroma.deltaE(a, b)).toBeGreaterThan(8);
    }
  });

  it("tells pale colours (dark checkmark) from strong ones (white checkmark)", () => {
    expect(isLightColor(WHITE)).toBe(true);
    expect(isLightColor(defaultColor)).toBe(true);
    expect(isLightColor(Colors.black)).toBe(false);
    expect(isLightColor(Colors["midblue-5"])).toBe(false);
  });
});

describe("toChroma", () => {
  it("never throws and treats transparent-like values as fully transparent", () => {
    for (const v of ["transparent", "", "none", " Transparent ", undefined, null]) {
      expect(toChroma(v).alpha()).toBe(0);
    }
  });

  it("falls back to the default colour for unknown values", () => {
    expect(toChroma("definitely not a colour").hex().toLowerCase()).toBe(
      defaultColor.hex().toLowerCase()
    );
  });

  it("keeps valid colours", () => {
    expect(toChroma("#ff0000").hex()).toBe("#ff0000");
  });
});
