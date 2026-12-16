import {
  TOGGLE_FETCH_SUPPRESS_MS,
  clearPendingRuleGraphRefsOnBlueprintSwitch,
  mirrorToggledGraphOntoPending,
  pendingRuleGraphSnapshotRef,
  pendingToggleOnlyRef,
  resolveRuleGraphBlueprint,
} from "@/Blueprint/state";
import type { BlueprintDefinition, RuleGroup } from "@/Blueprint/typings";
import { afterEach, describe, expect, it, vi } from "vitest";

const group = (id: string, enabled: boolean): RuleGroup => ({
  id,
  name: id,
  enabled,
  rules: [{ id: `${id}-r`, type: "single", expression: "a > 1", output: {}, enabled }],
});

const blueprint = (over: Partial<BlueprintDefinition> = {}): BlueprintDefinition =>
  ({
    externalId: "bp-1",
    name: "bp",
    ruleGroups: [group("g1", false)],
    ruleBundles: [],
    shapeRuleGroups: {},
    ...over,
  }) as BlueprintDefinition;

describe("mirrorToggledGraphOntoPending", () => {
  afterEach(() => clearPendingRuleGraphRefsOnBlueprintSwitch());

  it("does nothing while no structural snapshot is waiting for Recoil", () => {
    mirrorToggledGraphOntoPending(blueprint({ ruleGroups: [group("g1", true)] }));

    expect(pendingRuleGraphSnapshotRef.current).toBeNull();
  });

  it("gives a waiting snapshot the new flags, and keeps the structure only it knows", () => {
    pendingRuleGraphSnapshotRef.current = blueprint({
      ruleGroups: [group("g1", false), group("g-created", true)],
    });

    mirrorToggledGraphOntoPending(blueprint({ ruleGroups: [group("g1", true)] }));

    const pending = pendingRuleGraphSnapshotRef.current;
    expect(pending?.ruleGroups?.map((g) => [g.id, g.enabled])).toEqual([
      ["g1", true],
      ["g-created", true],
    ]);
    expect(pending?.ruleGroups?.[0]?.rules?.[0]?.enabled).toBe(true);
  });

  it("adds the shape assignments a toggle made without dropping the snapshot's own", () => {
    pendingRuleGraphSnapshotRef.current = blueprint({ shapeRuleGroups: { a: ["g1"] } });

    mirrorToggledGraphOntoPending(blueprint(), { a: ["g2"], b: ["g1"] });

    expect(pendingRuleGraphSnapshotRef.current?.shapeRuleGroups).toEqual({
      a: ["g1", "g2"],
      b: ["g1"],
    });
  });

  it("leaves another blueprint's snapshot alone", () => {
    const other = blueprint({ externalId: "bp-other" });
    pendingRuleGraphSnapshotRef.current = other;

    mirrorToggledGraphOntoPending(blueprint({ ruleGroups: [group("g1", true)] }));

    expect(pendingRuleGraphSnapshotRef.current).toBe(other);
  });

  it("is cleared with the toggle flag when the page moves to another blueprint", () => {
    pendingRuleGraphSnapshotRef.current = blueprint();
    pendingToggleOnlyRef.current = true;

    clearPendingRuleGraphRefsOnBlueprintSwitch();

    expect(pendingRuleGraphSnapshotRef.current).toBeNull();
    expect(pendingToggleOnlyRef.current).toBe(false);
  });
});

describe("resolveRuleGraphBlueprint", () => {
  afterEach(() => clearPendingRuleGraphRefsOnBlueprintSwitch());

  it("is Recoil's blueprint while nothing waits for it", () => {
    const recoil = blueprint();
    expect(resolveRuleGraphBlueprint(recoil)).toBe(recoil);
  });

  it("agrees with Recoil on every switch after a toggle, however long the snapshot lingers", () => {
    const waiting = blueprint({ ruleGroups: [group("g1", false), group("g-created", true)] });
    pendingRuleGraphSnapshotRef.current = waiting;
    const toggled = blueprint({ ruleGroups: [group("g1", true)] });

    mirrorToggledGraphOntoPending(toggled);
    const resolved = resolveRuleGraphBlueprint(toggled);

    expect(resolved?.ruleGroups?.find((g) => g.id === "g1")?.enabled).toBe(true);
    expect(resolved?.ruleGroups?.find((g) => g.id === "g-created")).toBeDefined();
  });
});

describe("pendingToggleOnlyRef", () => {
  afterEach(() => {
    pendingToggleOnlyRef.current = false;
    vi.useRealTimers();
  });

  it("is the newest change only while the toggle's own evaluation window lasts", () => {
    vi.useFakeTimers();
    pendingToggleOnlyRef.current = true;
    expect(pendingToggleOnlyRef.current).toBe(true);

    vi.advanceTimersByTime(TOGGLE_FETCH_SUPPRESS_MS - 1);
    expect(pendingToggleOnlyRef.current).toBe(true);

    vi.advanceTimersByTime(2);
    expect(pendingToggleOnlyRef.current).toBe(false);
  });

  it("starts its window again with every toggle", () => {
    vi.useFakeTimers();
    pendingToggleOnlyRef.current = true;
    vi.advanceTimersByTime(TOGGLE_FETCH_SUPPRESS_MS - 1_000);
    pendingToggleOnlyRef.current = true;
    vi.advanceTimersByTime(TOGGLE_FETCH_SUPPRESS_MS - 1_000);

    expect(pendingToggleOnlyRef.current).toBe(true);
  });

  it("ends at once when a structural change or a save says so", () => {
    pendingToggleOnlyRef.current = true;
    pendingToggleOnlyRef.current = false;

    expect(pendingToggleOnlyRef.current).toBe(false);
  });
});
