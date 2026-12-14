import { describe, expect, it } from "vitest";

import { findMatchingPropertyName } from "@/Blueprint/utils/find-matching-property";

describe("findMatchingPropertyName", () => {
  it("returns exact match", () => {
    expect(findMatchingPropertyName("materialGroup", ["name", "materialGroup"])).toBe(
      "materialGroup"
    );
  });

  it("matches case-insensitive", () => {
    expect(findMatchingPropertyName("MaterialGroup", ["materialGroup"])).toBe("materialGroup");
  });

  it("matches substring", () => {
    expect(findMatchingPropertyName("material", ["materialGroup", "name"])).toBe("materialGroup");
  });

  it("does not substring-match a single letter against a long property name", () => {
    expect(findMatchingPropertyName("E", ["governingSheBasePof", "materialGroup"])).toBeUndefined();
    expect(findMatchingPropertyName("A", ["governingSheBasePof"])).toBeUndefined();
  });
});
