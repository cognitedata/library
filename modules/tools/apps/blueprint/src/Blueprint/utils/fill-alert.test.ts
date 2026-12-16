import { describe, expect, it } from "vitest";
import { alertFillTier, alertFillTierToSidebarSeverity, isAlertingFill } from "./fill-alert";

describe("fill-alert", () => {
  it("classifies red and orange hue bands", () => {
    expect(alertFillTier("#ff0000")).toBe("red");
    expect(alertFillTier("#ff8800")).toBe("orange");
    expect(alertFillTier("#00ff00")).toBeNull();
  });

  it("returns null for missing or invalid fills", () => {
    expect(alertFillTier(undefined)).toBeNull();
    expect(alertFillTier("not-a-color")).toBeNull();
    expect(isAlertingFill(undefined)).toBe(false);
    expect(isAlertingFill("not-a-color")).toBe(false);
  });

  it("maps tier to sidebar severity labels", () => {
    expect(alertFillTierToSidebarSeverity("red")).toBe("high risk");
    expect(alertFillTierToSidebarSeverity("orange")).toBe("medium risk");
  });

  it("reuses cached hue lookups for repeated fills", () => {
    expect(alertFillTier("#ff0000")).toBe("red");
    expect(alertFillTier("#ff0000")).toBe("red");
    expect(isAlertingFill("#ff8800")).toBe(true);
  });
});
