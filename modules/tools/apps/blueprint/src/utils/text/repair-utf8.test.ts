import { describe, expect, it } from "vitest";
import { repairMisdecodedUtf8 } from "./repair-utf8";

/** What an ingestion that decodes UTF-8 bytes as Latin-1 turns `text` into. */
const misdecode = (text: string): string =>
  Array.from(new TextEncoder().encode(text), (byte) => String.fromCharCode(byte)).join("");

describe("repairMisdecodedUtf8", () => {
  it.each([
    ["Â°F", "°F"],
    ["Â°C", "°C"],
    ["mÂ³/h", "m³/h"],
    ["Âµm", "µm"],
    ["Ã©", "é"],
    ["lbf/inÂ²", "lbf/in²"],
    ["BTU/h/ftÂ²/Â°F", "BTU/h/ft²/°F"],
    ["Ã…Â²", "Å²"],
  ])("repairs %s", (broken, fixed) => {
    expect(repairMisdecodedUtf8(broken)).toBe(fixed);
  });

  it.each([
    ["°F", "°F"],
    ["psi", "psi"],
    ["m³/h", "m³/h"],
    ["", ""],
    ["Âx", "Âx"],
    ["Â°F ≥", "Â°F ≥"],
    ["Â", "Â"],
    ["µ?", "µ?"],
    ["?°F/min", "?°F/min"],
    ["€/MWh", "€/MWh"],
  ])("leaves %j unchanged", (text, expected) => {
    expect(repairMisdecodedUtf8(text)).toBe(expected);
  });

  it("round-trips text that was misdecoded", () => {
    for (const text of ["°F", "°C", "m³/h", "µm", "é", "kg/m³", "% °C"]) {
      expect(repairMisdecodedUtf8(misdecode(text))).toBe(text);
    }
  });

  it("round-trips text that was misdecoded as Windows-1252", () => {
    const cp1252 = new Map([[0x85, "\u2026"]]);
    const misdecode1252 = (text: string) =>
      Array.from(
        new TextEncoder().encode(text),
        (byte) => cp1252.get(byte) ?? String.fromCharCode(byte)
      ).join("");
    expect(repairMisdecodedUtf8(misdecode1252("Å²"))).toBe("Å²");
  });

  it("is idempotent", () => {
    expect(repairMisdecodedUtf8(repairMisdecodedUtf8("Â°F"))).toBe("°F");
  });
});
