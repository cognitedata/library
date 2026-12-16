import { describe, expect, it } from "vitest";
import {
  canonicalizeSemanticRuleFillColor,
  normalizeNewRuleFillOpacity,
  normalizeRelationRuleFillOpacity,
} from "./ruleFillOpacity";

describe("canonicalizeSemanticRuleFillColor", () => {
  it("maps neon green to canonical green preserving alpha", () => {
    expect(canonicalizeSemanticRuleFillColor("rgba(0, 255, 0, 0.25)")).toBe(
      "rgba(34, 197, 94, 0.25)"
    );
  });

  it("maps pure red to canonical red preserving alpha", () => {
    expect(canonicalizeSemanticRuleFillColor("rgb(255, 0, 0)")).toBe("rgb(239, 68, 68)");
  });

  it("leaves orange alerting hues unchanged", () => {
    expect(canonicalizeSemanticRuleFillColor("#ff8800")).toBe("#ff8800");
  });
});

describe("normalizeNewRuleFillOpacity", () => {
  it("applies default alpha to opaque hex presets without changing hue", () => {
    const out = normalizeNewRuleFillOpacity("#ff0000");
    expect(out).toBe("rgba(255, 0, 0, 0.25)");
  });

  it("preserves translucent rgba alpha from the color picker", () => {
    const out = normalizeNewRuleFillOpacity("rgba(34, 197, 94, 0.15)");
    expect(out).toBe("rgba(34, 197, 94, 0.15)");
  });
});

describe("normalizeRelationRuleFillOpacity", () => {
  it("applies relation default alpha to opaque hex presets without changing hue", () => {
    expect(normalizeRelationRuleFillOpacity("#ff0000")).toBe("rgba(255, 0, 0, 0.65)");
  });

  it("upgrades legacy scalar default alpha", () => {
    expect(normalizeRelationRuleFillOpacity("rgba(34, 197, 94, 0.25)")).toBe(
      "rgba(34, 197, 94, 0.65)"
    );
  });

  it("returns empty string for blank fills", () => {
    expect(canonicalizeSemanticRuleFillColor(undefined)).toBe("");
    expect(normalizeNewRuleFillOpacity("  ")).toBe("  ");
    expect(normalizeRelationRuleFillOpacity(undefined)).toBe("");
  });

  it("returns original fill when color parsing fails", () => {
    expect(canonicalizeSemanticRuleFillColor("not-a-color")).toBe("not-a-color");
    expect(normalizeNewRuleFillOpacity("not-a-color")).toBe("not-a-color");
    expect(normalizeRelationRuleFillOpacity("not-a-color")).toBe("not-a-color");
  });

  it("maps high red hues to canonical red", () => {
    expect(canonicalizeSemanticRuleFillColor("rgb(255, 10, 10)")).toBe("rgb(239, 68, 68)");
  });

  it("normalizeNewRuleFillOpacity applies default alpha to rgb presets", () => {
    expect(normalizeNewRuleFillOpacity("rgb(10, 20, 30)")).toBe("rgba(10, 20, 30, 0.25)");
  });

  it("normalizeRelationRuleFillOpacity preserves custom translucent alpha", () => {
    expect(normalizeRelationRuleFillOpacity("rgba(34, 197, 94, 0.15)")).toBe(
      "rgba(34, 197, 94, 0.15)"
    );
  });

  it("normalizeNewRuleFillOpacity leaves non-preset named colors unchanged when opaque", () => {
    expect(normalizeNewRuleFillOpacity("hsl(120, 100%, 50%)")).toBe("hsl(120, 100%, 50%)");
  });

  it("canonicalizeSemanticRuleFillColor maps green hues in the 60-165 range", () => {
    expect(canonicalizeSemanticRuleFillColor("rgb(0, 200, 0)")).toBe("rgb(34, 197, 94)");
  });

  it("normalizeRelationRuleFillOpacity applies relation alpha to rgb presets", () => {
    expect(normalizeRelationRuleFillOpacity("rgb(255, 0, 0)")).toBe("rgba(255, 0, 0, 0.65)");
  });

  it("normalizeNewRuleFillOpacity returns empty string for undefined fill", () => {
    expect(normalizeNewRuleFillOpacity(undefined)).toBe("");
  });
});
