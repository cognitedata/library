import { describe, expect, it } from "vitest";
import { repairMisdecodedUtf8 } from "./repair-utf8";

describe("repairMisdecodedUtf8", () => {
  it.each([
    ["Â°F", "°F"],
    ["Â°C", "°C"],
    ["mÂ³/h", "m³/h"],
    ["Âµm", "µm"],
    ["Ã©", "é"],
    ["Ã…Â²", "Å²"],
  ])("repairs %s to %s", (broken, fixed) => {
    expect(repairMisdecodedUtf8(broken)).toBe(fixed);
  });

  it.each(["°F", "psi", "m³/h", "", "Âx", "€/MWh"])("leaves %j unchanged", (text) => {
    expect(repairMisdecodedUtf8(text)).toBe(text);
  });

  it("is idempotent", () => {
    expect(repairMisdecodedUtf8(repairMisdecodedUtf8("Â°F"))).toBe("°F");
  });
});
