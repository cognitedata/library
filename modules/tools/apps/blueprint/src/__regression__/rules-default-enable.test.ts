/**
 * REGRESSION: withDefaultEnable logic (D1 load state).
 *
 * History: broke 6+ times across two plans. The invariants:
 *   1. First load (or blueprint switch): groups/rules/bundles take the state this user left on this
 *      blueprint (stored in this browser, see rule-toggle-storage.ts). Nothing stored (the first
 *      ever open, or the store cannot be read) means everything is off; the flags saved with the
 *      blueprint are never trusted. Reopen-restores is covered in rule-toggles-restore-on-reopen.
 *   2. Same-blueprint refetch (post-save invalidation): user's existing enabled state is preserved.
 *      A group, rule or bundle only the server snapshot has (another user added it) starts off,
 *      whatever the server says: only what this user stored, or what this tab itself created (it
 *      reaches the live source through its own structural save), is on.
 *
 * The bug pattern: a refetch after a save call would reset user toggles back to false because
 * the liveBlueprint reference was stale or the isFirstLoad check compared wrong fields.
 *
 * LOCK: do NOT change applyDefaultEnableToBlueprint without updating these tests.
 * IMPORTANT: tests import the real function — do NOT re-implement the logic inline.
 */

import { describe, expect, it } from "vitest";
import type { BlueprintDefinition } from "../Blueprint/typings";
import {
  applyDefaultEnableToBlueprint,
  mergeLiveRuleToggleSource,
  mergePendingRuleGraphOntoBlueprint,
} from "../Blueprint/utils/blueprint-load-utils";

function makeDefinition(overrides: Partial<BlueprintDefinition> = {}): BlueprintDefinition {
  return {
    externalId: "bp-1",
    ornateShapes: [],
    shapeRuleGroups: {},
    ruleGroups: [
      {
        id: "rg-1",
        name: "Group 1",
        enabled: true,
        rules: [
          {
            id: "r-1",
            enabled: true,
            expression: "x > 0",
            type: "single",
            output: {},
            propertyBinding: [],
          },
        ],
      },
    ],
    ruleBundles: [{ id: "b-1", name: "Bundle 1", enabled: true, ruleGroupIds: ["rg-1"] }],
    ...overrides,
  } as BlueprintDefinition;
}

describe("applyDefaultEnableToBlueprint", () => {
  describe("first load (isFirstLoad=true), nothing stored", () => {
    it("keeps rule groups present in sidebar data", () => {
      const result = applyDefaultEnableToBlueprint(makeDefinition(), null, true);
      expect(result.ruleGroups).toHaveLength(1);
      expect(result.ruleGroups?.[0]?.name).toBe("Group 1");
    });

    it("forces group enabled to false", () => {
      const result = applyDefaultEnableToBlueprint(makeDefinition(), null, true);
      expect(result.ruleGroups?.[0]?.enabled).toBe(false);
    });

    it("forces rule enabled to false", () => {
      const result = applyDefaultEnableToBlueprint(makeDefinition(), null, true);
      expect(result.ruleGroups?.[0]?.rules?.[0]?.enabled).toBe(false);
    });

    it("forces bundle enabled to false", () => {
      const result = applyDefaultEnableToBlueprint(makeDefinition(), null, true);
      expect(result.ruleBundles?.[0]?.enabled).toBe(false);
    });

    it("forces to false even when liveBlueprint has group enabled=true", () => {
      const live = makeDefinition();
      const result = applyDefaultEnableToBlueprint(makeDefinition(), live, true);
      expect(result.ruleGroups?.[0]?.enabled).toBe(false);
    });
  });

  describe("first load (isFirstLoad=true), the user's state stored", () => {
    const stored = {
      groups: { "rg-1": true },
      bundles: { "b-1": true },
      rules: { "r-1": true },
    };

    it("restores group, rule and bundle", () => {
      const result = applyDefaultEnableToBlueprint(makeDefinition(), null, true, stored);
      expect(result.ruleGroups?.[0]?.enabled).toBe(true);
      expect(result.ruleGroups?.[0]?.rules?.[0]?.enabled).toBe(true);
      expect(result.ruleBundles?.[0]?.enabled).toBe(true);
    });

    it("restores off just as well, whatever the saved blueprint says", () => {
      const result = applyDefaultEnableToBlueprint(makeDefinition(), null, true, {
        groups: { "rg-1": false },
        bundles: { "b-1": false },
        rules: { "r-1": false },
      });
      expect(result.ruleGroups?.[0]?.enabled).toBe(false);
      expect(result.ruleGroups?.[0]?.rules?.[0]?.enabled).toBe(false);
      expect(result.ruleBundles?.[0]?.enabled).toBe(false);
    });

    it("an empty stored state is the same as nothing stored", () => {
      const result = applyDefaultEnableToBlueprint(makeDefinition(), null, true, {
        groups: {},
        bundles: {},
        rules: {},
      });
      expect(result.ruleGroups?.[0]?.enabled).toBe(false);
      expect(result.ruleBundles?.[0]?.enabled).toBe(false);
    });

    it("ignores the live blueprint of an earlier visit", () => {
      const live = makeDefinition();
      const result = applyDefaultEnableToBlueprint(makeDefinition(), live, true, {
        groups: { "rg-1": false },
        bundles: { "b-1": false },
        rules: { "r-1": false },
      });
      expect(result.ruleGroups?.[0]?.enabled).toBe(false);
    });
  });

  describe("same-blueprint refetch (isFirstLoad=false)", () => {
    it("preserves group enabled=true from liveBlueprint", () => {
      const live = makeDefinition({
        ruleGroups: [{ ...makeDefinition().ruleGroups![0]!, enabled: true }],
      });
      const fresh = makeDefinition();
      const result = applyDefaultEnableToBlueprint(fresh, live, false);
      expect(result.ruleGroups?.[0]?.enabled).toBe(true);
    });

    it("preserves group enabled=false from liveBlueprint (user toggled off)", () => {
      const live = makeDefinition({
        ruleGroups: [{ ...makeDefinition().ruleGroups![0]!, enabled: false }],
      });
      const fresh = makeDefinition();
      const result = applyDefaultEnableToBlueprint(fresh, live, false);
      expect(result.ruleGroups?.[0]?.enabled).toBe(false);
    });

    it("preserves rule enabled=true from liveBlueprint", () => {
      const liveGroup = {
        ...makeDefinition().ruleGroups![0]!,
        rules: [{ ...makeDefinition().ruleGroups![0]!.rules![0]!, enabled: true }],
      };
      const live = makeDefinition({ ruleGroups: [liveGroup] });
      const result = applyDefaultEnableToBlueprint(makeDefinition(), live, false);
      expect(result.ruleGroups?.[0]?.rules?.[0]?.enabled).toBe(true);
    });

    it("starts off a group only the server snapshot has, however the server flags it (another user added it)", () => {
      const live = makeDefinition({ ruleGroups: [], ruleBundles: [] });
      const result = applyDefaultEnableToBlueprint(makeDefinition(), live, false);
      expect(result.ruleGroups?.[0]?.enabled).toBe(false);
      expect(result.ruleGroups?.[0]?.rules?.[0]?.enabled).toBe(false);
      expect(result.ruleBundles?.[0]?.enabled).toBe(false);
    });

    it("starts off a rule only the server snapshot has, in a group Recoil holds", () => {
      const group = makeDefinition().ruleGroups![0]!;
      const added = { ...group.rules![0]!, id: "r-added", enabled: true };
      const live = makeDefinition({ ruleGroups: [{ ...group, enabled: true }] });
      const fresh = makeDefinition({ ruleGroups: [{ ...group, rules: [...group.rules!, added] }] });
      const result = applyDefaultEnableToBlueprint(fresh, live, false);
      expect(result.ruleGroups?.[0]?.enabled).toBe(true);
      expect(result.ruleGroups?.[0]?.rules?.map((r) => [r.id, r.enabled])).toEqual([
        ["r-1", true],
        ["r-added", false],
      ]);
    });

    it("restores what this user stored for a group Recoil does not hold", () => {
      const live = makeDefinition({ ruleGroups: [], ruleBundles: [] });
      const result = applyDefaultEnableToBlueprint(makeDefinition(), live, false, {
        groups: { "rg-1": true },
        bundles: { "b-1": true },
        rules: { "r-1": true },
      });
      expect(result.ruleGroups?.[0]?.enabled).toBe(true);
      expect(result.ruleGroups?.[0]?.rules?.[0]?.enabled).toBe(true);
      expect(result.ruleBundles?.[0]?.enabled).toBe(true);
    });

    it("starts a group this tab created on, through the snapshots of its own structural save", () => {
      const live = makeDefinition({ ruleGroups: [], ruleBundles: [] });
      const ownSave = makeDefinition();
      const source = mergeLiveRuleToggleSource(live, ownSave);
      const result = applyDefaultEnableToBlueprint(makeDefinition(), source, false);
      expect(result.ruleGroups?.[0]?.enabled).toBe(true);
      expect(result.ruleGroups?.[0]?.rules?.[0]?.enabled).toBe(true);
      expect(result.ruleBundles?.[0]?.enabled).toBe(true);
    });

    it("preserves bundle enabled=true from liveBlueprint", () => {
      const live = makeDefinition({
        ruleBundles: [{ ...makeDefinition().ruleBundles![0]!, enabled: true }],
      });
      const result = applyDefaultEnableToBlueprint(makeDefinition(), live, false);
      expect(result.ruleBundles?.[0]?.enabled).toBe(true);
    });

    it("explicit user toggle sets group enabled true on refetch", () => {
      const live = makeDefinition({
        ruleGroups: [{ ...makeDefinition().ruleGroups![0]!, enabled: true }],
      });
      const fresh = makeDefinition({
        ruleGroups: [{ ...makeDefinition().ruleGroups![0]!, enabled: false }],
      });
      const result = applyDefaultEnableToBlueprint(fresh, live, false);
      expect(result.ruleGroups?.[0]?.enabled).toBe(true);
    });
  });

  describe("no groups or bundles", () => {
    it("returns definition unchanged when no groups or bundles", () => {
      const def = makeDefinition({ ruleGroups: [], ruleBundles: [] });
      const result = applyDefaultEnableToBlueprint(def, null, true);
      expect(result).toBe(def);
    });
  });
});

describe("mergePendingRuleGraphOntoBlueprint", () => {
  const group = () => makeDefinition().ruleGroups![0]!;

  it("keeps Recoil's switches when the pending snapshot is older", () => {
    const recoil = makeDefinition({ ruleGroups: [{ ...group(), enabled: false }] });
    const pending = makeDefinition({ ruleGroups: [{ ...group(), enabled: true }] });
    const merged = mergePendingRuleGraphOntoBlueprint(recoil, pending);
    expect(merged.ruleGroups?.[0]?.enabled).toBe(false);
  });

  it("adds the groups and bundles only the pending snapshot knows", () => {
    const recoil = makeDefinition();
    const pending = makeDefinition({
      ruleGroups: [group(), { ...group(), id: "rg-2", name: "Group 2" }],
      ruleBundles: [
        ...(makeDefinition().ruleBundles ?? []),
        { id: "b-2", name: "Bundle 2", enabled: true, ruleGroupIds: ["rg-2"] },
      ],
    });
    const merged = mergePendingRuleGraphOntoBlueprint(recoil, pending);
    expect(merged.ruleGroups?.map((g) => g.id)).toEqual(["rg-1", "rg-2"]);
    expect(merged.ruleBundles?.map((b) => b.id)).toEqual(["b-1", "b-2"]);
  });

  it("keeps the shape assignments and the structure Recoil gained since", () => {
    const recoil = makeDefinition({
      ruleGroups: [group(), { ...group(), id: "rg-agent", name: "Agent" }],
      shapeRuleGroups: { "shape-1": ["rg-1"], "shape-2": ["rg-agent"] },
    });
    const pending = makeDefinition({ shapeRuleGroups: { "shape-1": ["rg-1"] } });
    const merged = mergePendingRuleGraphOntoBlueprint(recoil, pending);
    expect(merged.shapeRuleGroups).toEqual({ "shape-1": ["rg-1"], "shape-2": ["rg-agent"] });
    expect(merged.ruleGroups?.map((g) => g.id)).toEqual(["rg-1", "rg-agent"]);
  });

  it("merges when pending snapshot lacks externalId but blueprintKey matches base", () => {
    const id = "bp-123";
    const recoil = makeDefinition({ externalId: id });
    const pending = makeDefinition({
      externalId: undefined,
      ruleGroups: [group(), { ...group(), id: "rg-2", name: "Group 2" }],
    });
    const merged = mergePendingRuleGraphOntoBlueprint(recoil, pending, id);
    expect(merged.ruleGroups?.map((g) => g.id)).toEqual(["rg-1", "rg-2"]);
  });

  it("leaves another blueprint's snapshot out", () => {
    const recoil = makeDefinition();
    const pending = makeDefinition({
      externalId: "bp-other",
      ruleGroups: [group(), { ...group(), id: "rg-2", name: "Group 2" }],
    });
    expect(mergePendingRuleGraphOntoBlueprint(recoil, pending)).toBe(recoil);
  });
});
