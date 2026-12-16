/**
 * REGRESSION: rule/group/bundle toggle visual state and individual rule toggle behavior.
 *
 * History:
 * - Rule switch showed "checked" when parent group/bundle was off (opacity dimmed only).
 * - Individual rule toggles appeared broken: switch snapped back / clicks were no-ops when
 *   bundle was disabled but rule.enabled stayed true in blueprint data (2026-05-26).
 *
 * LOCK: do NOT change Switch `checked` bindings or handleToggleRuleSwitch without updating these tests.
 * IMPORTANT: tests import the real functions — do NOT re-implement the logic inline.
 */

import { describe, expect, it } from "vitest";
import {
  applyIndividualRuleToggle,
  computeGroupCheckedState,
  computeRuleCheckedState,
  computeRuleSwitchChecked,
} from "../Blueprint/utils/rule-toggle-utils";

const GROUP_ID = "group-1";
const BUNDLE_ID = "bundle-1";
const RULE_A = "rule-a";
const RULE_B = "rule-b";

function makeGroup(
  overrides?: Partial<{ enabled: boolean; rules: { id: string; enabled?: boolean }[] }>
) {
  return {
    id: GROUP_ID,
    enabled: overrides?.enabled ?? true,
    rules: overrides?.rules ?? [
      { id: RULE_A, enabled: true },
      { id: RULE_B, enabled: true },
    ],
  };
}

describe("rule toggle visual state", () => {
  describe("computeRuleCheckedState — rule switch inside a group inside a bundle", () => {
    it("on when rule enabled, group enabled, bundle enabled (parentDisabled=false)", () => {
      expect(computeRuleCheckedState(true, true, false)).toBe(true);
    });
    it("off when rule itself is disabled", () => {
      expect(computeRuleCheckedState(false, true, false)).toBe(false);
    });
    it("off when parent group is disabled", () => {
      expect(computeRuleCheckedState(true, false, false)).toBe(false);
    });
    it("off when parent bundle is disabled (parentDisabled=true)", () => {
      expect(computeRuleCheckedState(true, true, true)).toBe(false);
    });
    it("off when both group and bundle are disabled", () => {
      expect(computeRuleCheckedState(true, false, true)).toBe(false);
    });
    it("treats undefined ruleEnabled as enabled", () => {
      expect(computeRuleCheckedState(undefined, true, false)).toBe(true);
    });
    it("treats undefined groupEnabled as enabled", () => {
      expect(computeRuleCheckedState(true, undefined, false)).toBe(true);
    });
  });

  describe("computeGroupCheckedState — group switch inside a bundle", () => {
    it("on when group and bundle are both enabled", () => {
      expect(computeGroupCheckedState(true, true)).toBe(true);
    });
    it("off when group is disabled", () => {
      expect(computeGroupCheckedState(false, true)).toBe(false);
    });
    it("off when bundle is disabled", () => {
      expect(computeGroupCheckedState(true, false)).toBe(false);
    });
    it("treats undefined groupEnabled as enabled", () => {
      expect(computeGroupCheckedState(undefined, true)).toBe(true);
    });
    it("treats undefined bundleEnabled as enabled", () => {
      expect(computeGroupCheckedState(true, undefined)).toBe(true);
    });
  });

  describe("computeRuleSwitchChecked — parent hierarchy", () => {
    it("shows off when rule.enabled is true but bundle is disabled", () => {
      expect(
        computeRuleSwitchChecked({ ruleEnabled: true, groupEnabled: true, bundleEnabled: false })
      ).toBe(false);
    });

    it("shows off when rule.enabled is true but group is disabled", () => {
      expect(computeRuleSwitchChecked({ ruleEnabled: true, groupEnabled: false })).toBe(false);
    });

    it("shows on when rule, group and bundle are on, and when the parents are not flagged at all", () => {
      expect(
        computeRuleSwitchChecked({ ruleEnabled: true, groupEnabled: true, bundleEnabled: true })
      ).toBe(true);
      expect(computeRuleSwitchChecked({})).toBe(true);
    });

    it("shows off for a rule that is off, whatever its parents say", () => {
      expect(
        computeRuleSwitchChecked({ ruleEnabled: false, groupEnabled: true, bundleEnabled: true })
      ).toBe(false);
    });
  });

  describe("applyIndividualRuleToggle — individual rule switch mutations", () => {
    it("auto-enables bundle and isolates siblings when turning rule on inside disabled bundle", () => {
      const result = applyIndividualRuleToggle({
        ruleGroups: [makeGroup()],
        ruleBundles: [{ id: BUNDLE_ID, enabled: false }],
        groupId: GROUP_ID,
        ruleId: RULE_A,
        on: true,
        groupEnabled: true,
        containingBundle: { id: BUNDLE_ID, enabled: false },
      });

      const group = result.ruleGroups.find((g) => g.id === GROUP_ID)!;
      expect(result.ruleBundles.find((b) => b.id === BUNDLE_ID)?.enabled).toBe(true);
      expect(group.rules?.find((r) => r.id === RULE_A)?.enabled).toBe(true);
      expect(group.rules?.find((r) => r.id === RULE_B)?.enabled).toBe(false);
    });

    it("isolates siblings when turning rule on inside disabled group (ungrouped)", () => {
      const result = applyIndividualRuleToggle({
        ruleGroups: [makeGroup({ enabled: false })],
        ruleBundles: [],
        groupId: GROUP_ID,
        ruleId: RULE_A,
        on: true,
        groupEnabled: false,
      });

      const group = result.ruleGroups.find((g) => g.id === GROUP_ID)!;
      expect(group.enabled).toBe(true);
      expect(group.rules?.find((r) => r.id === RULE_A)?.enabled).toBe(true);
      expect(group.rules?.find((r) => r.id === RULE_B)?.enabled).toBe(false);
    });

    it("disables only the target rule when turning off (bundle unchanged)", () => {
      const result = applyIndividualRuleToggle({
        ruleGroups: [makeGroup()],
        ruleBundles: [{ id: BUNDLE_ID, enabled: true }],
        groupId: GROUP_ID,
        ruleId: RULE_A,
        on: false,
        groupEnabled: true,
        containingBundle: { id: BUNDLE_ID, enabled: true },
      });

      const group = result.ruleGroups.find((g) => g.id === GROUP_ID)!;
      expect(group.rules?.find((r) => r.id === RULE_A)?.enabled).toBe(false);
      expect(group.rules?.find((r) => r.id === RULE_B)?.enabled).toBe(true);
      expect(result.ruleBundles.find((b) => b.id === BUNDLE_ID)?.enabled).toBe(true);
    });

    it("enables both rules for complementary TS threshold pair when cold-starting from disabled bundle", () => {
      const result = applyIndividualRuleToggle({
        ruleGroups: [
          {
            id: GROUP_ID,
            enabled: true,
            rules: [
              {
                id: RULE_A,
                enabled: true,
                type: "single",
                expression: "latest_value < 230",
                output: { fill: "#ef4444" },
              },
              {
                id: RULE_B,
                enabled: true,
                type: "single",
                expression: "latest_value >= 230",
                output: { fill: "#22c55e" },
              },
            ],
          },
        ],
        ruleBundles: [{ id: BUNDLE_ID, enabled: false }],
        groupId: GROUP_ID,
        ruleId: RULE_A,
        on: true,
        groupEnabled: true,
        containingBundle: { id: BUNDLE_ID, enabled: false },
      });

      const group = result.ruleGroups.find((g) => g.id === GROUP_ID)!;
      expect(group.rules?.find((r) => r.id === RULE_A)?.enabled).toBe(true);
      expect(group.rules?.find((r) => r.id === RULE_B)?.enabled).toBe(true);
    });

    it("changes rule.enabled when bundle off but rule.enabled was already true (no-op persist regression)", () => {
      const result = applyIndividualRuleToggle({
        ruleGroups: [
          makeGroup({
            rules: [
              { id: RULE_A, enabled: true },
              { id: RULE_B, enabled: false },
            ],
          }),
        ],
        ruleBundles: [{ id: BUNDLE_ID, enabled: false }],
        groupId: GROUP_ID,
        ruleId: RULE_A,
        on: true,
        groupEnabled: true,
        containingBundle: { id: BUNDLE_ID, enabled: false },
      });

      expect(result.ruleBundles.find((b) => b.id === BUNDLE_ID)?.enabled).toBe(true);
      const group = result.ruleGroups.find((g) => g.id === GROUP_ID)!;
      expect(group.rules?.find((r) => r.id === RULE_B)?.enabled).toBe(false);
    });

    it("keeps siblings enabled when re-enabling rule after group toggle (use latest groupEnabled, not stale false)", () => {
      const bpGroups = [
        makeGroup({
          enabled: true,
          rules: [
            { id: RULE_A, enabled: false },
            { id: RULE_B, enabled: true },
          ],
        }),
      ];
      const stalePropResult = applyIndividualRuleToggle({
        ruleGroups: bpGroups,
        ruleBundles: [],
        groupId: GROUP_ID,
        ruleId: RULE_A,
        on: true,
        groupEnabled: false,
      });
      expect(stalePropResult.ruleGroups[0].rules?.find((r) => r.id === RULE_B)?.enabled).toBe(
        false
      );

      const latestStateResult = applyIndividualRuleToggle({
        ruleGroups: bpGroups,
        ruleBundles: [],
        groupId: GROUP_ID,
        ruleId: RULE_A,
        on: true,
        groupEnabled: true,
      });
      expect(latestStateResult.ruleGroups[0].rules?.find((r) => r.id === RULE_A)?.enabled).toBe(
        true
      );
      expect(latestStateResult.ruleGroups[0].rules?.find((r) => r.id === RULE_B)?.enabled).toBe(
        true
      );
    });
  });
});
