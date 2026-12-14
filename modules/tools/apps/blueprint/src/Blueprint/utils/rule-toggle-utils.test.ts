import { describe, expect, it } from "vitest";
import {
  type ToggleRuleBundle,
  type ToggleRuleGroup,
  addedRuleGroupAssignments,
  disableImportedRuleGroup,
  isRuleGroupEffectivelyOff,
  isToggleOnlyChange,
  reconcileToggleHierarchy,
  withToggleFlagsFrom,
  withoutToggleFlags,
} from "./rule-toggle-utils";

describe("reconcileToggleHierarchy", () => {
  it("derives bundle enabled when at least one member group is enabled", () => {
    const groups: ToggleRuleGroup[] = [
      { id: "g1", enabled: false, rules: [{ id: "r1", enabled: true }] },
      { id: "g2", enabled: true, rules: [{ id: "r2", enabled: true }] },
    ];
    const bundles: ToggleRuleBundle[] = [{ id: "b1", enabled: false, ruleGroupIds: ["g1", "g2"] }];

    const result = reconcileToggleHierarchy(groups, bundles);
    expect(result.ruleBundles[0]?.enabled).toBe(true);
  });

  it("derives bundle disabled when all member groups are disabled", () => {
    const groups: ToggleRuleGroup[] = [
      { id: "g1", enabled: false, rules: [{ id: "r1", enabled: true }] },
      { id: "g2", enabled: false, rules: [{ id: "r2", enabled: true }] },
    ];
    const bundles: ToggleRuleBundle[] = [{ id: "b1", enabled: true, ruleGroupIds: ["g1", "g2"] }];

    const result = reconcileToggleHierarchy(groups, bundles);
    expect(result.ruleBundles[0]?.enabled).toBe(false);
  });

  it("disables a group when it has at least one rule and all rules are enabled === false", () => {
    const groups: ToggleRuleGroup[] = [
      {
        id: "g1",
        enabled: true,
        rules: [
          { id: "r1", enabled: false },
          { id: "r2", enabled: false },
        ],
      },
      {
        id: "g2",
        enabled: true,
        rules: [
          { id: "r3", enabled: false },
          { id: "r4", enabled: true },
        ],
      },
    ];
    const bundles: ToggleRuleBundle[] = [{ id: "b1", enabled: true, ruleGroupIds: ["g1"] }];

    const result = reconcileToggleHierarchy(groups, bundles);
    // g1 has all rules off -> becomes enabled: false
    expect(result.ruleGroups[0]?.enabled).toBe(false);
    // g2 has at least one rule on -> stays enabled: true
    expect(result.ruleGroups[1]?.enabled).toBe(true);
    // b1 contains only g1, which became disabled -> b1 derives enabled: false
    expect(result.ruleBundles[0]?.enabled).toBe(false);
  });

  it("preserves enabled state for group with no rules", () => {
    const groups: ToggleRuleGroup[] = [
      { id: "g-empty-on", enabled: true, rules: [] },
      { id: "g-empty-off", enabled: false, rules: [] },
      { id: "g-no-rules-prop", enabled: true },
    ];
    const bundles: ToggleRuleBundle[] = [];

    const result = reconcileToggleHierarchy(groups, bundles);
    expect(result.ruleGroups[0]?.enabled).toBe(true);
    expect(result.ruleGroups[1]?.enabled).toBe(false);
    expect(result.ruleGroups[2]?.enabled).toBe(true);
  });

  it("preserves flag on empty bundles or bundles with unresolvable group ids", () => {
    const groups: ToggleRuleGroup[] = [
      { id: "g1", enabled: true, rules: [{ id: "r1", enabled: true }] },
    ];
    const bundles: ToggleRuleBundle[] = [
      { id: "b-empty-on", enabled: true, ruleGroupIds: [] },
      { id: "b-empty-off", enabled: false, ruleGroupIds: [] },
      { id: "b-no-members", enabled: true },
      { id: "b-unresolvable", enabled: false, ruleGroupIds: ["missing-group"] },
    ];

    const result = reconcileToggleHierarchy(groups, bundles);
    expect(result.ruleBundles[0]?.enabled).toBe(true);
    expect(result.ruleBundles[1]?.enabled).toBe(false);
    expect(result.ruleBundles[2]?.enabled).toBe(true);
    expect(result.ruleBundles[3]?.enabled).toBe(false);
  });

  it("derives bundles independently when a group belongs to multiple bundles", () => {
    const groups: ToggleRuleGroup[] = [
      { id: "g-shared", enabled: false, rules: [{ id: "r1", enabled: true }] },
      { id: "g-other", enabled: true, rules: [{ id: "r2", enabled: true }] },
    ];
    const bundles: ToggleRuleBundle[] = [
      { id: "b1", enabled: true, ruleGroupIds: ["g-shared"] },
      { id: "b2", enabled: false, ruleGroupIds: ["g-shared", "g-other"] },
    ];

    const result = reconcileToggleHierarchy(groups, bundles);
    // b1 only has g-shared (off) -> derives off
    expect(result.ruleBundles[0]?.enabled).toBe(false);
    // b2 has g-other (on) -> derives on
    expect(result.ruleBundles[1]?.enabled).toBe(true);
  });

  it("returns unchanged array references when nothing changed", () => {
    const groups: ToggleRuleGroup[] = [
      { id: "g1", enabled: true, rules: [{ id: "r1", enabled: true }] },
      { id: "g2", enabled: false, rules: [{ id: "r2", enabled: false }] },
    ];
    const bundles: ToggleRuleBundle[] = [
      { id: "b1", enabled: true, ruleGroupIds: ["g1"] },
      { id: "b2", enabled: false, ruleGroupIds: ["g2"] },
      { id: "b-empty", enabled: false, ruleGroupIds: [] },
    ];

    const result = reconcileToggleHierarchy(groups, bundles);
    expect(result.ruleGroups).toBe(groups);
    expect(result.ruleBundles).toBe(bundles);
  });
});

describe("disableImportedRuleGroup", () => {
  it("sets the group and every rule to an explicit enabled: false without touching the input", () => {
    const group = {
      id: "g",
      enabled: true,
      rules: [{ id: "a", enabled: true }, { id: "b" }, { id: "c", enabled: false }],
    };
    const out = disableImportedRuleGroup(group);
    expect(out.enabled).toBe(false);
    expect(out.rules.map((r) => r.enabled)).toEqual([false, false, false]);
    expect(group.enabled).toBe(true);
    expect(group.rules[0]?.enabled).toBe(true);
  });

  it("handles a group without rules", () => {
    const bare: ToggleRuleGroup = { id: "g" };
    expect(disableImportedRuleGroup(bare)).toEqual({ id: "g", enabled: false, rules: [] });
  });
});

describe("isRuleGroupEffectivelyOff", () => {
  const bundles: ToggleRuleBundle[] = [
    { id: "b-off", enabled: false, ruleGroupIds: ["in-off", "in-both"] },
    { id: "b-on", enabled: true, ruleGroupIds: ["in-both", "in-on"] },
    { id: "b-off-2", ruleGroupIds: ["in-two-off"], enabled: false },
    { id: "b-off-3", ruleGroupIds: ["in-two-off"], enabled: false },
    { id: "b-no-members" },
  ];

  it("is off when the group itself is off, whatever its bundles say", () => {
    expect(isRuleGroupEffectivelyOff({ id: "x", enabled: false }, bundles)).toBe(true);
    expect(isRuleGroupEffectivelyOff({ id: "in-on", enabled: false }, bundles)).toBe(true);
  });

  it("is off when it sits in bundles and every one of them is off", () => {
    expect(isRuleGroupEffectivelyOff({ id: "in-off", enabled: true }, bundles)).toBe(true);
    expect(isRuleGroupEffectivelyOff({ id: "in-two-off" }, bundles)).toBe(true);
  });

  it("is on when one bundle holding it is on, or when it sits in none", () => {
    expect(isRuleGroupEffectivelyOff({ id: "in-both", enabled: true }, bundles)).toBe(false);
    expect(isRuleGroupEffectivelyOff({ id: "free", enabled: true }, bundles)).toBe(false);
    expect(isRuleGroupEffectivelyOff({ id: "free" }, undefined)).toBe(false);
    expect(isRuleGroupEffectivelyOff({ id: "free" }, [{ enabled: false }])).toBe(false);
  });
});

describe("withoutToggleFlags", () => {
  it("drops the flag of a group and of its rules, nothing else, and does not mutate", () => {
    const group = { id: "g", name: "G", enabled: false, rules: [{ id: "r", enabled: true, x: 1 }] };

    expect(withoutToggleFlags(group)).toEqual({ id: "g", name: "G", rules: [{ id: "r", x: 1 }] });
    expect(group.enabled).toBe(false);
    expect(group.rules[0]?.enabled).toBe(true);
  });

  it("handles a bundle, a group without rules and values that are not objects", () => {
    expect(withoutToggleFlags({ id: "b", enabled: true, ruleGroupIds: ["g"] })).toEqual({
      id: "b",
      ruleGroupIds: ["g"],
    });
    expect(withoutToggleFlags({ id: "g", enabled: true })).toEqual({ id: "g" });
    expect(withoutToggleFlags(undefined as unknown as ToggleRuleGroup)).toBeUndefined();
  });
});

describe("withToggleFlagsFrom", () => {
  const groups: ToggleRuleGroup[] = [
    {
      id: "g1",
      enabled: false,
      rules: [
        { id: "r1", enabled: false },
        { id: "r2", enabled: true },
      ],
    },
    { id: "g2", enabled: true, rules: [{ id: "r3", enabled: true }] },
  ];

  it("takes the flags of the same ids, also those of rules, and keeps ids it does not know", () => {
    const source: ToggleRuleGroup[] = [
      {
        id: "g1",
        enabled: true,
        rules: [
          { id: "r1", enabled: true },
          { id: "r2", enabled: true },
        ],
      },
      { id: "elsewhere", enabled: false },
    ];

    const out = withToggleFlagsFrom(groups, source);

    expect(out?.[0]).toMatchObject({
      id: "g1",
      enabled: true,
      rules: [{ enabled: true }, { enabled: true }],
    });
    expect(out?.[1]).toBe(groups[1]);
    expect(out).toHaveLength(2);
  });

  it("returns the array itself when nothing differs, and the input when a side is missing", () => {
    expect(
      withToggleFlagsFrom(
        groups,
        groups.map((g) => ({ ...g }))
      )
    ).toBe(groups);
    expect(withToggleFlagsFrom(undefined, groups)).toBeUndefined();
    expect(withToggleFlagsFrom(groups, undefined)).toBe(groups);
  });

  it("handles bundles", () => {
    const bundles: ToggleRuleBundle[] = [{ id: "b", enabled: false }];
    expect(withToggleFlagsFrom(bundles, [{ id: "b", enabled: true }])).toEqual([
      { id: "b", enabled: true },
    ]);
  });
});

describe("addedRuleGroupAssignments", () => {
  it("lists the ids each shape gained", () => {
    expect(
      addedRuleGroupAssignments({ a: ["g1"], b: ["g1"] }, { a: ["g1", "g2"], b: ["g1"], c: ["g3"] })
    ).toEqual({ a: ["g2"], c: ["g3"] });
  });

  it("is empty for the same object, nothing, or only removals", () => {
    const same = { a: ["g1"] };
    expect(addedRuleGroupAssignments(same, same)).toEqual({});
    expect(addedRuleGroupAssignments(undefined, undefined)).toEqual({});
    expect(addedRuleGroupAssignments({ a: ["g1", "g2"] }, { a: ["g1"] })).toEqual({});
  });
});

describe("isToggleOnlyChange", () => {
  type Def = {
    name?: string;
    shapeRuleGroups?: Record<string, string[]>;
    ruleGroups?: ToggleRuleGroup[];
    ruleBundles?: ToggleRuleBundle[];
  };
  const expression = { type: "single", expression: "a > 1" };
  const base = (): Def => ({
    name: "bp",
    shapeRuleGroups: { s: ["g"] },
    ruleGroups: [{ id: "g", enabled: false, rules: [{ id: "r", enabled: false, ...expression }] }],
    ruleBundles: [{ id: "b", enabled: false, ruleGroupIds: ["g"] }],
  });

  it("is true for the same object and for nothing on either side compared with itself", () => {
    const d = base();
    expect(isToggleOnlyChange(d, d)).toBe(true);
    expect(isToggleOnlyChange<Def>(undefined, undefined)).toBe(true);
  });

  it("is false when one side is missing", () => {
    expect(isToggleOnlyChange(undefined, base())).toBe(false);
    expect(isToggleOnlyChange(base(), undefined)).toBe(false);
  });

  it("is true for flipped flags on a group, its rules and a bundle", () => {
    const before = base();
    const after: Def = {
      ...before,
      ruleGroups: [
        {
          id: "g",
          enabled: true,
          rules: [{ ...before.ruleGroups![0]!.rules![0]!, enabled: true }],
        },
      ],
      ruleBundles: [{ id: "b", enabled: true, ruleGroupIds: before.ruleBundles![0]!.ruleGroupIds }],
    };
    expect(isToggleOnlyChange(before, after)).toBe(true);
  });

  it("is false for a different rule list, a changed rule, a bundle member, an assignment or a field", () => {
    const before = base();
    expect(
      isToggleOnlyChange(before, {
        ...before,
        ruleGroups: [{ ...before.ruleGroups![0]!, rules: [] }],
      })
    ).toBe(false);
    expect(
      isToggleOnlyChange(before, {
        ...before,
        ruleGroups: [
          {
            id: "g",
            enabled: false,
            rules: [{ id: "r", enabled: false, type: "single", expression: "a > 2" }],
          },
        ],
      })
    ).toBe(false);
    expect(
      isToggleOnlyChange(before, {
        ...before,
        ruleBundles: [{ id: "b", enabled: false, ruleGroupIds: [] }],
      })
    ).toBe(false);
    expect(isToggleOnlyChange(before, { ...before, shapeRuleGroups: { s: ["g"] } })).toBe(false);
    expect(isToggleOnlyChange(before, { ...before, name: "other" })).toBe(false);
    expect(isToggleOnlyChange(before, { ...before, ruleGroups: [] })).toBe(false);
    expect(isToggleOnlyChange(before, { ...before, ruleBundles: undefined })).toBe(false);
  });
});
