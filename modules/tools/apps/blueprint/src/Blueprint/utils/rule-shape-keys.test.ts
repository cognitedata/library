import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import type { Node as KonvaNode } from "konva/lib/Node";
import { describe, expect, it, vi } from "vitest";

import {
  expandRuleEvalShapeKeyCandidates,
  findKonvaNodeById,
  findLatestEvalOutputs,
  konvaNodeMatchesShapeKey,
  konvaNodeRuleKey,
  lookupRuleGroupResults,
  lookupRuleGroupResultsByShapeId,
  lookupRuleGroupResultsMerged,
  ornateExportShapeRuleKey,
  ruleEvalShapeKeyCandidates,
  ruleUiShapeKeyFromGroups,
} from "./rule-shape-keys";

function mockNode(partial: {
  id?: string;
  attrsId?: string;
  idFn?: () => string;
}): KonvaNode {
  return {
    id: partial.idFn ?? (() => partial.id ?? ""),
    attrs: partial.attrsId != null ? { id: partial.attrsId } : {},
  } as KonvaNode;
}

describe("ornateExportShapeRuleKey", () => {
  it("prefers attrs.id over fallback", () => {
    expect(ornateExportShapeRuleKey({ id: "shape-1" }, "fallback")).toBe("shape-1");
  });

  it("uses fallback when attrs id is blank", () => {
    expect(ornateExportShapeRuleKey({ id: "  " }, "fallback")).toBe("fallback");
  });
});

describe("konvaNodeRuleKey", () => {
  it("prefers attrs.id over node.id()", () => {
    expect(konvaNodeRuleKey(mockNode({ id: "konva-id", attrsId: "attrs-id" }))).toBe("attrs-id");
  });
});

describe("konvaNodeMatchesShapeKey", () => {
  it("matches node.id or attrs.id", () => {
    const node = mockNode({ id: "a", attrsId: "b" });
    expect(konvaNodeMatchesShapeKey(node, "a")).toBe(true);
    expect(konvaNodeMatchesShapeKey(node, "b")).toBe(true);
    expect(konvaNodeMatchesShapeKey(node, "c")).toBe(false);
  });
});

describe("ruleEvalShapeKeyCandidates", () => {
  it("includes canonical, konva id, and ui alias keys", () => {
    const node = mockNode({ id: "legacy", attrsId: "canonical" });
    const shapeRuleGroups: BlueprintDefinition["shapeRuleGroups"] = {
      legacy: ["group-1"],
    };
    expect(ruleEvalShapeKeyCandidates(node, shapeRuleGroups)).toEqual(["canonical", "legacy"]);
  });
});

describe("expandRuleEvalShapeKeyCandidates", () => {
  it("adds parent asset key and persisted alias keys", () => {
    const node = mockNode({ attrsId: "ann-1-shape-abc12345-6789-4def-9012-3456789abcde" });
    const results: Record<string, RuleOutput[]> = {
      "ann-1-shape-abc12345-6789-4def-9012-3456789abcde-extra": [{ id: "g1", fill: "#fff" }],
    };
    const keys = expandRuleEvalShapeKeyCandidates(
      node,
      { "ann-1-shape-abc12345-6789-4def-9012-3456789abcde-extra": ["g1"] },
      results
    );
    expect(keys).toContain("abc12345-6789-4def-9012-3456789abcde");
    expect(keys).toContain("ann-1-shape-abc12345-6789-4def-9012-3456789abcde-extra");
  });
});

describe("lookup helpers", () => {
  const results: Record<string, RuleOutput[]> = {
    "shape-1": [{ id: "rule-1", fill: "#f00" }],
    "shape-2": [
      { id: "rule-1", fill: "#f00" },
      { id: "rule-2", fill: "#0f0" },
    ],
  };

  it("lookupRuleGroupResults returns first matching candidate", () => {
    expect(lookupRuleGroupResults(results, ["missing", "shape-1"])).toEqual([
      { id: "rule-1", fill: "#f00" },
    ]);
  });

  it("lookupRuleGroupResultsMerged deduplicates by rule id", () => {
    expect(lookupRuleGroupResultsMerged(results, ["shape-1", "shape-2"])).toEqual([
      { id: "rule-1", fill: "#f00" },
      { id: "rule-2", fill: "#0f0" },
    ]);
  });

  it("lookupRuleGroupResultsByShapeId falls back to stage lookup", () => {
    const node = mockNode({ attrsId: "shape-1" });
    const stage = {
      find: vi.fn(() => [node]),
    };
    expect(lookupRuleGroupResultsByShapeId(results, "shape-1", stage as never)).toEqual([
      { id: "rule-1", fill: "#f00" },
    ]);
    expect(findKonvaNodeById(stage as never, "shape-1")).toBe(node);
  });
});

describe("ruleUiShapeKeyFromGroups", () => {
  it("prefers alias key when canonical group is empty", () => {
    const node = mockNode({ id: "legacy", attrsId: "canonical" });
    const groups: BlueprintDefinition["shapeRuleGroups"] = { legacy: ["g1"] };
    expect(ruleUiShapeKeyFromGroups(groups, node)).toBe("legacy");
  });

  it("returns canonical key when it has assignments", () => {
    const node = mockNode({ id: "legacy", attrsId: "canonical" });
    const groups: BlueprintDefinition["shapeRuleGroups"] = { canonical: ["g1"] };
    expect(ruleUiShapeKeyFromGroups(groups, node)).toBe("canonical");
  });
});

describe("findLatestEvalOutputs", () => {
  it("returns outputs for first matching candidate key", () => {
    const evaluation = [
      { shapeKey: "other", output: [{ id: "x" }] },
      { shapeKey: "shape-1", output: [{ id: "rule-1", fill: "#f00" }] },
    ];
    expect(findLatestEvalOutputs(evaluation, ["missing", "shape-1"])).toEqual([
      { id: "rule-1", fill: "#f00" },
    ]);
    expect(findLatestEvalOutputs(undefined, ["shape-1"])).toBeUndefined();
  });
});

describe("konvaNodeMatchesShapeKey edge cases", () => {
  it("returns false for empty id or missing id function", () => {
    expect(konvaNodeMatchesShapeKey(mockNode({ id: "a" }), "")).toBe(false);
    expect(konvaNodeMatchesShapeKey({ attrs: {} } as KonvaNode, "a")).toBe(false);
  });
});

describe("ruleEvalShapeKeyCandidates and expand aliases", () => {
  it("includes ui alias from shapeRuleGroups", () => {
    const node = mockNode({ id: "legacy-id", attrsId: "canonical-id" });
    const keys = ruleEvalShapeKeyCandidates(node, { "legacy-id": ["g1"] });
    expect(keys).toContain("legacy-id");
    expect(keys).toContain("canonical-id");
  });

  it("expandRuleEvalShapeKeyCandidates adds parent asset key from composite id", () => {
    const parentUuid = "abc12345-6789-4def-9012-3456789abcde";
    const node = mockNode({ attrsId: `ann-1-shape-${parentUuid}` });
    const expanded = expandRuleEvalShapeKeyCandidates(node, {}, {});
    expect(expanded).toContain(parentUuid);
  });

  it("lookupRuleGroupResults skips blank candidate keys", () => {
    expect(lookupRuleGroupResults({ "shape-1": [{ id: "r1" }] }, ["", "shape-1"])).toEqual([
      { id: "r1" },
    ]);
    expect(lookupRuleGroupResults({}, ["missing"])).toBeUndefined();
  });

  it("findLatestEvalOutputs skips blank keys in candidate list", () => {
    const evaluation = [{ shapeKey: "shape-1", output: [{ id: "r1" }] }];
    expect(findLatestEvalOutputs(evaluation, ["", "shape-1"])).toEqual([{ id: "r1" }]);
  });
});
