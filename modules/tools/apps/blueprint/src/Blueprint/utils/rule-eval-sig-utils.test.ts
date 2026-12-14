import type { BlueprintDefinition } from "@/Blueprint/typings";
import {
  computeAffectedGroupIds,
  parseBundlesFromSig,
  parseGroupsFromSig,
} from "./rule-eval-sig-utils";

describe("rule-eval-sig-utils", () => {
  describe("parseGroupsFromSig", () => {
    it("parses group enabled flags before bundle segment", () => {
      const map = parseGroupsFromSig("g1:1:r1|g2:0:r2~b1:1");
      expect(map.get("g1")).toBe(true);
      expect(map.get("g2")).toBe(false);
    });
  });

  describe("parseBundlesFromSig", () => {
    it("parses bundle enabled flags after tilde", () => {
      const map = parseBundlesFromSig("g1:1~b1:1|b2:0");
      expect(map.get("b1")).toBe(true);
      expect(map.get("b2")).toBe(false);
    });
  });

  describe("computeAffectedGroupIds", () => {
    const bp: BlueprintDefinition = {
      ruleGroups: [
        { id: "g1", name: "G1", tags: ["pump"], rules: [] },
        { id: "g2", name: "G2", tags: ["valve"], rules: [] },
        { id: "generic", name: "Generic", rules: [] },
      ],
      ruleBundles: [{ id: "b1", name: "Bundle", ruleGroupIds: ["g2"], enabled: true }],
    } as unknown as BlueprintDefinition;

    it("returns changed group ids when only tagged groups toggle", () => {
      const affected = computeAffectedGroupIds("g1:0~", "g1:1~", bp);
      expect(affected).toEqual(new Set(["g1"]));
    });

    it("returns null when bundle toggle expands to a bulk-apply member group", () => {
      const affected = computeAffectedGroupIds("g1:1~b1:0", "g1:1~b1:1", bp);
      expect(affected).toBeNull();
    });

    it("returns null when a generic (no-tag) group changes", () => {
      const affected = computeAffectedGroupIds("generic:0~", "generic:1~", bp);
      expect(affected).toBeNull();
    });

    it("returns null when any group present in prevSig is missing from newSig", () => {
      const affected = computeAffectedGroupIds("g1:1|g2:1~", "g1:1~", bp);
      expect(affected).toBeNull();
    });

    it("returns null when any bundle present in prevSig is missing from newSig", () => {
      const affected = computeAffectedGroupIds("g1:1~b1:1", "g1:1~", bp);
      expect(affected).toBeNull();
    });

    it("handles undefined blueprint when bundle membership changes", () => {
      const affected = computeAffectedGroupIds("~b1:0", "~b1:1", undefined);
      expect(affected).toEqual(new Set());
    });
  });
});
