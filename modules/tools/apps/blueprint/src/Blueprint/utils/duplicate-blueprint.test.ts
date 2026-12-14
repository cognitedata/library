import { describe, expect, it } from "vitest";

import { makeBlueprintDefinition } from "@/test-utils/factories";

import {
  defaultDuplicateName,
  duplicateBlueprintDefinition,
  duplicateBlueprintWithIds,
} from "./duplicate-blueprint";

const owner = { email: "me@test.com", role: "editor" as const };

describe("duplicateBlueprintDefinition", () => {
  const source = makeBlueprintDefinition({
    externalId: "bp-src",
    name: "Plant A",
    visibility: "PUBLIC",
    accessRights: [{ email: "x@test.com", access: "WRITE" }],
    ornateShapes: [
      { attrs: { id: "shape-1", type: "RECT" }, className: "Rect", children: [] },
    ] as never,
    ruleGroups: [
      {
        id: "local-g",
        name: "Local",
        rules: [{ id: "local-r", type: "single", expression: "x > 1", output: {} }],
      },
      {
        id: "lib-g",
        name: "Library",
        isGlobal: true,
        rules: [{ id: "lib-r", type: "single", expression: "y", output: {} }],
      },
    ] as never,
    ruleBundles: [
      { id: "local-b", name: "Mine", ruleGroupIds: ["local-g", "lib-g"] },
      { id: "lib-b", name: "PS7", isGlobal: true, ruleGroupIds: ["lib-g", "not-here"] },
    ],
    shapeRuleGroups: { "shape-1": ["local-g", "lib-g"] },
  });
  const copy = duplicateBlueprintDefinition(source, {
    externalId: "bp-copy",
    name: "Copy of Plant A",
    visibility: "PRIVATE",
    accessRights: [],
    owner,
  });

  it("gives the blueprint's own groups, rules and bundles new ids", () => {
    const local = copy.ruleGroups?.find((g) => g.name === "Local");
    expect(local?.id).not.toBe("local-g");
    expect(local?.rules[0].id).not.toBe("local-r");
    const bundle = copy.ruleBundles?.find((b) => b.name === "Mine");
    expect(bundle?.id).not.toBe("local-b");
    expect(bundle?.ruleGroupIds).toEqual([local?.id, "lib-g"]);
    expect(copy.shapeRuleGroups).toEqual({ "shape-1": [local?.id, "lib-g"] });
  });

  it("keeps library groups and bundles linked, without touching library membership", () => {
    expect(copy.ruleGroups?.find((g) => g.id === "lib-g")?.rules[0].id).toBe("lib-r");
    const lib = copy.ruleBundles?.find((b) => b.id === "lib-b");
    expect(lib?.ruleGroupIds).toEqual(["lib-g"]);
  });

  it("is a new private blueprint owned by the current user, without the sharing list", () => {
    expect(copy.externalId).toBe("bp-copy");
    expect(copy.name).toBe("Copy of Plant A");
    expect(copy.createdBy).toEqual(owner);
    expect(copy.visibility).toBe("PRIVATE");
    expect(copy.accessRights).toEqual([]);
    expect(copy.ornateShapes).toBe(source.ornateShapes);
  });

  it("names the copy after the original", () => {
    expect(defaultDuplicateName("Plant A")).toBe("Copy of Plant A");
    expect(defaultDuplicateName("  ")).toBe("Copy of Untitled Blueprint");
  });
});

describe("duplicateBlueprintWithIds", () => {
  const source = makeBlueprintDefinition({
    externalId: "bp-src",
    name: "Plant A",
    description: "Plant A",
    ornateShapes: [
      { attrs: { id: "sheet", type: "FILE_URL" }, className: "Group", children: [] },
      { attrs: { id: "box", type: "RECT" }, className: "Rect", children: [] },
    ] as never,
    ruleGroups: [
      {
        id: "local-g",
        name: "Local",
        tags: ["pump"],
        rules: [{ id: "local-r", type: "single", expression: "x", output: {} }],
      },
    ] as never,
    ruleBundles: [{ id: "local-b", name: "Mine", tags: ["unit"], ruleGroupIds: ["local-g"] }],
    shapeRuleGroups: { sheet: ["local-g"], box: ["local-g"] },
  });
  const { definition: copy, ids } = duplicateBlueprintWithIds(source, {
    externalId: "bp-copy",
    name: "Copy of Plant A",
    visibility: "PRIVATE",
    accessRights: [],
    owner,
    inheritedRuleGroups: { box: ["local-g"] },
  });

  it("copies tags of groups and bundles", () => {
    expect(copy.ruleGroups?.[0].tags).toEqual(["pump"]);
    expect(copy.ruleBundles?.[0].tags).toEqual(["unit"]);
  });

  it("says which new id each group, rule and bundle got", () => {
    expect(ids.groups.get("local-g")).toBe(copy.ruleGroups?.[0].id);
    expect(ids.rules.get("local-r")).toBe(copy.ruleGroups?.[0].rules[0].id);
    expect(ids.bundles.get("local-b")).toBe(copy.ruleBundles?.[0].id);
  });

  it("keeps inherited groups inherited instead of saving them as assignments", () => {
    expect(copy.shapeRuleGroups).toEqual({ sheet: [ids.groups.get("local-g")] });
  });

  it("names the description after the copy when it was the source's name", () => {
    expect(copy.description).toBe("Copy of Plant A");
    const own = duplicateBlueprintDefinition(
      { ...source, description: "Main process area" },
      { externalId: "c", name: "C", visibility: "PRIVATE", accessRights: [], owner }
    );
    expect(own.description).toBe("Main process area");
  });
});
