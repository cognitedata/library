import { applyRuleOutputToShape, planCanvasPass } from "@/Blueprint/Blueprint/blueprint-canvas.lib";
/**
 * REGRESSION: which rule groups, bundles and rules are on must come back when a blueprint is
 * reopened, however long after (also after a restart), and what the canvas shows must be what the
 * switches say.
 *
 * History: the on/off state was part of the saved blueprint (config nodes and rule metadata), yet
 * the first load forced everything off, so every open started with all switches off whatever was
 * left on. Copies of the state lived in the drawer, in pending snapshots and in the server
 * definition, and a reader could pick another copy than the switches showed: annotation boxes
 * stayed painted by a group whose switch was off, and a toggle of another bundle then wiped them.
 *
 * LOCK: on/off is per-user view state in localStorage (rule-toggle-storage.ts), restored before the
 * first evaluation, never written to CDF and never a reason to save. Unknown ids start off, ids that
 * no longer exist are ignored, and any storage failure means "all off".
 */
import { latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import {
  SCHEDULE_RULE_STATE_EVAL_EVENT,
  computeRuleEnabledSig,
  useRuleGroupEvaluation,
} from "@/Blueprint/Blueprint/useRuleGroupEvaluation";
import { pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type { BlueprintDefinition, RuleBundle, RuleGroup, RuleOutput } from "@/Blueprint/typings";
import {
  applyDefaultEnableToBlueprint,
  mergeLiveRuleToggleSource,
} from "@/Blueprint/utils/blueprint-load-utils";
import { applyRuleScope, deriveShapeRuleGroups } from "@/Blueprint/utils/rule-targeting";
import {
  MAX_STORED_RULE_TOGGLE_BLUEPRINTS,
  RULE_TOGGLES_INDEX_KEY,
  readRuleToggles,
  rememberRuleToggles,
  ruleToggleScope,
  ruleToggleStorageKey,
  snapshotRuleToggles,
  storeRuleToggles,
  writeRuleToggles,
} from "@/Blueprint/utils/rule-toggle-storage";
import { isToggleOnlyChange } from "@/Blueprint/utils/rule-toggle-utils";
import { reconcileToggleHierarchy } from "@/Blueprint/utils/rule-toggle-utils";
import { createMockCogniteClient, renderHookWithProviders } from "@/test-utils";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import { FakeDms } from "@/test-utils/fake-dms";
import { BP, makeService, richBlueprint } from "@/test-utils/save-fixtures";
import * as appSdk from "@cognite/app-sdk/react";
import { act, waitFor } from "@testing-library/react";
import Konva from "konva";
import { useRecoilValue } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const retrieveAssets = vi.hoisted(() => vi.fn());
const retrieveTimeSeries = vi.hoisted(() => vi.fn());
const resolveAssetInstanceSpacesViaViewList = vi.hoisted(() => vi.fn());
const resolveAssetInstanceSpacesAcrossCandidateViews = vi.hoisted(() => vi.fn());
const fetchRelationReverseBatchCached = vi.hoisted(() => vi.fn());
const hydrateRelationRefsFromQueryCache = vi.hoisted(() => vi.fn(() => false));
const enrichShapeLinkedRefFromKonvaStage = vi.hoisted(() => vi.fn());
const collectAssetDrawingShapeKeysFromStage = vi.hoisted(() => vi.fn(() => [] as string[]));
const collectDiagramAnnotationDrawingShapeKeysFromStage = vi.hoisted(() =>
  vi.fn(() => [] as string[])
);

// Consumed via direct hook import; stubbed so the test controls the Cognite client instance.
vi.mock("@cognite/app-sdk/react", () => ({
  useCogniteSdk: vi.fn(),
}));

// Consumed via a direct hook import; mocking it avoids building the full provider tree for this test.
vi.mock("@/contexts/AppConfigContext", async () => {
  const { getAppSettingsFromNode } = await import("@/Blueprint/service/app-settings.service");
  return {
    useAppConfig: () => ({
      config: getAppSettingsFromNode(),
      application: {},
      accessControl: { superuserGroupIds: [], editorGroupIds: [] },
      isLoading: false,
      canEdit: false,
      setConfig: vi.fn(),
      setAccessControl: vi.fn(),
    }),
  };
});

// Static helper functions have no injection seam; stubbed so the test controls asset and time series data.
vi.mock("@/utils/cdf/cdm-helpers", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/cdm-helpers")>();
  return {
    ...actual,
    retrieveAssets,
    retrieveTimeSeries,
    resolveAssetInstanceSpacesViaViewList,
    resolveAssetInstanceSpacesAcrossCandidateViews,
    cdmAssetToLegacy: (row: { externalId?: string; name?: string }) => ({
      externalId: row.externalId,
      name: row.name,
      id: row.externalId,
    }),
    cdmTimeSeriesToLegacy: (row: { externalId?: string; name?: string }) => ({
      externalId: row.externalId,
      name: row.name,
      id: row.externalId,
    }),
  };
});

// Static cache functions have no injection seam; stubbed to control relation query responses.
vi.mock("@/Blueprint/utils/relation-query-cache", () => ({
  fetchRelationReverseBatchCached,
  hydrateRelationRefsFromQueryCache,
}));

// Stage extraction helpers have no injection seam; stubbed to mock shape keys without a real stage.
vi.mock("@/Blueprint/utils/relation-badge-from-cache", async (importOriginal) => {
  const actual =
    await importOriginal<typeof import("@/Blueprint/utils/relation-badge-from-cache")>();
  return {
    ...actual,
    enrichShapeLinkedRefFromKonvaStage,
    collectAssetDrawingShapeKeysFromStage,
    collectDiagramAnnotationDrawingShapeKeysFromStage,
  };
});

// No retry waits: the code under test calls DMS through these wrappers.
vi.mock("@/utils/cdf/dms-concurrency", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/dms-concurrency")>();
  return {
    ...actual,
    withDmsRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
    withDmsLeafRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
  };
});

const scope = (over: Partial<Parameters<typeof ruleToggleStorageKey>[0]> = {}) => ({
  project: "proj",
  userId: "user-1",
  blueprintExternalId: "bp-1",
  ...over,
});

const rule = (id: string, enabled?: boolean) =>
  makeRule({ id, ...(enabled === undefined ? {} : { enabled }) });

/** The definition as DMS holds it for a blueprint whose groups were switched on in older versions. */
function serverDefinition(): BlueprintDefinition {
  return makeBlueprintDefinition({
    externalId: "bp-1",
    ruleGroups: [
      makeRuleGroup({
        id: "g-safety",
        name: "Likelihood of Failure",
        enabled: true,
        rules: [rule("r-safety-a", true), rule("r-safety-b", true)],
      }),
      makeRuleGroup({
        id: "g-critical",
        name: "Critical Equipment",
        enabled: true,
        rules: [rule("r-critical", true)],
      }),
      makeRuleGroup({
        id: "g-other",
        name: "Other",
        enabled: true,
        rules: [rule("r-other", true)],
      }),
    ],
    ruleBundles: [
      {
        id: "b-critical",
        name: "Critical Equipment - Unit A - PS7",
        ruleGroupIds: ["g-critical"],
        enabled: true,
      },
      { id: "b-core", name: "Core", ruleGroupIds: ["g-safety", "g-other"], enabled: true },
    ],
  });
}

const flagsOf = (def: Pick<BlueprintDefinition, "ruleGroups" | "ruleBundles">) => ({
  groups: Object.fromEntries((def.ruleGroups ?? []).map((g) => [g.id, g.enabled])),
  rules: Object.fromEntries(
    (def.ruleGroups ?? []).flatMap((g) => g.rules.map((r) => [r.id, r.enabled]))
  ),
  bundles: Object.fromEntries((def.ruleBundles ?? []).map((b) => [b.id, b.enabled])),
});

describe("per-user storage of the rule switches", () => {
  beforeEach(() => localStorage.clear());
  afterEach(() => vi.unstubAllGlobals());

  it("keeps a state under blueprint.ruleToggles.v1:<project>:<user>:<blueprint> and reads it back", () => {
    writeRuleToggles(scope(), {
      groups: { g1: true },
      bundles: { b1: false },
      rules: { r1: true },
    });

    expect(ruleToggleStorageKey(scope())).toBe("blueprint.ruleToggles.v1:proj:user-1:bp-1");
    expect(localStorage.getItem("blueprint.ruleToggles.v1:proj:user-1:bp-1")).not.toBeNull();
    const state = readRuleToggles(scope());
    expect(state).toMatchObject({
      groups: { g1: true },
      bundles: { b1: false },
      rules: { r1: true },
    });
    expect(state?.updatedAt).toBeGreaterThan(0);
  });

  it("reads nothing before anything was stored", () => {
    expect(readRuleToggles(scope())).toBeNull();
  });

  it("keeps users, projects and blueprints apart", () => {
    writeRuleToggles(scope(), { groups: { g1: true }, bundles: {}, rules: {} });
    writeRuleToggles(scope({ userId: "user-2" }), {
      groups: { g1: false },
      bundles: {},
      rules: {},
    });

    expect(readRuleToggles(scope())?.groups.g1).toBe(true);
    expect(readRuleToggles(scope({ userId: "user-2" }))?.groups.g1).toBe(false);
    expect(readRuleToggles(scope({ project: "other" }))).toBeNull();
    expect(readRuleToggles(scope({ blueprintExternalId: "bp-2" }))).toBeNull();
  });

  it("a later write updates its ids and keeps the ids it does not mention", () => {
    writeRuleToggles(scope(), { groups: { g1: true, g2: true }, bundles: {}, rules: {} });
    writeRuleToggles(scope(), { groups: { g2: false }, bundles: {}, rules: {} });

    expect(readRuleToggles(scope())?.groups).toEqual({ g1: true, g2: false });
  });

  it("knows the user the way the blueprint service does: uid, else email", () => {
    expect(ruleToggleScope({ project: "p" }, { uid: "u", email: "e@x.com" }, "bp")?.userId).toBe(
      "u"
    );
    expect(ruleToggleScope({ project: "p" }, { email: "e@x.com" }, "bp")?.userId).toBe("e@x.com");
    expect(ruleToggleScope({ project: "p" }, {}, "bp")).toBeUndefined();
    expect(ruleToggleScope({ project: "p" }, undefined, "bp")).toBeUndefined();
    expect(ruleToggleScope({}, { uid: "u" }, "bp")).toBeUndefined();
    expect(ruleToggleScope({ project: "p" }, { uid: "u" }, undefined)).toBeUndefined();
  });

  it("reads unreadable or foreign values as nothing stored", () => {
    const key = ruleToggleStorageKey(scope());
    for (const raw of ["not json", "[]", "null", "42", '"x"']) {
      localStorage.setItem(key, raw);
      expect(readRuleToggles(scope()), raw).toBeNull();
    }
    localStorage.setItem(
      key,
      JSON.stringify({ groups: { g1: true, g2: "yes", g3: 1 }, bundles: "no", rules: [] })
    );
    expect(readRuleToggles(scope())).toMatchObject({
      groups: { g1: true },
      bundles: {},
      rules: {},
    });
  });

  /** A store whose reads and writes can be made to fail, in place of the browser's. */
  function stubStore(options: { failRead?: boolean; failWrite?: (key: string) => boolean }) {
    const data = new Map<string, string>();
    const writes: string[] = [];
    vi.stubGlobal("localStorage", {
      getItem: (key: string) => {
        if (options.failRead) throw new DOMException("denied", "SecurityError");
        return data.get(key) ?? null;
      },
      setItem: (key: string, value: string) => {
        writes.push(key);
        if (options.failWrite?.(key)) throw new DOMException("full", "QuotaExceededError");
        data.set(key, value);
      },
      removeItem: (key: string) => void data.delete(key),
      clear: () => data.clear(),
      key: (i: number) => [...data.keys()][i] ?? null,
      get length() {
        return data.size;
      },
    });
    return { data, writes };
  }

  it("falls back to nothing stored when the browser refuses to read, and never throws", () => {
    stubStore({ failRead: true });

    expect(() => readRuleToggles(scope())).not.toThrow();
    expect(readRuleToggles(scope())).toBeNull();
  });

  it("never throws when the browser refuses to write or the store is full", () => {
    const { data, writes } = stubStore({ failWrite: () => true });

    expect(() =>
      writeRuleToggles(scope(), { groups: { g1: true }, bundles: {}, rules: {} })
    ).not.toThrow();
    expect(writes.length).toBeGreaterThan(0);
    expect(data.size).toBe(0);
    expect(readRuleToggles(scope())).toBeNull();
  });

  it("reads and writes nothing, without error, where there is no localStorage at all", () => {
    vi.stubGlobal("localStorage", undefined);

    expect(() =>
      writeRuleToggles(scope(), { groups: { g1: true }, bundles: {}, rules: {} })
    ).not.toThrow();
    expect(readRuleToggles(scope())).toBeNull();
  });

  it("makes room by dropping the least recently used states when the store is full", () => {
    const newKey = ruleToggleStorageKey(scope({ blueprintExternalId: "new" }));
    let refusals = 1;
    const { data } = stubStore({
      failWrite: (key) => {
        if (key !== newKey || refusals === 0) return false;
        refusals -= 1;
        return true;
      },
    });
    for (let i = 0; i < 12; i += 1) {
      writeRuleToggles(scope({ blueprintExternalId: `old-${i}` }), {
        groups: { g1: true },
        bundles: {},
        rules: {},
      });
    }

    writeRuleToggles(scope({ blueprintExternalId: "new" }), {
      groups: { g1: false },
      bundles: {},
      rules: {},
    });

    expect(JSON.parse(data.get(newKey) ?? "{}").groups).toEqual({ g1: false });
    expect(readRuleToggles(scope({ blueprintExternalId: "old-0" }))).toBeNull();
    expect(readRuleToggles(scope({ blueprintExternalId: "old-11" }))).not.toBeNull();
  });

  it("keeps the 200 most recently used blueprints", () => {
    const total = MAX_STORED_RULE_TOGGLE_BLUEPRINTS + 5;
    for (let i = 0; i < total; i += 1) {
      writeRuleToggles(scope({ blueprintExternalId: `bp-${i}` }), {
        groups: { g1: true },
        bundles: {},
        rules: {},
      });
      // bp-0 is used again and again, so it must outlive its turn.
      if (i % 10 === 0) readRuleToggles(scope({ blueprintExternalId: "bp-0" }));
    }

    expect(readRuleToggles(scope({ blueprintExternalId: "bp-0" }))).not.toBeNull();
    expect(readRuleToggles(scope({ blueprintExternalId: "bp-1" }))).toBeNull();
    expect(readRuleToggles(scope({ blueprintExternalId: `bp-${total - 1}` }))).not.toBeNull();
    const index = JSON.parse(localStorage.getItem(RULE_TOGGLES_INDEX_KEY) ?? "[]") as string[];
    expect(index.length).toBeLessThanOrEqual(MAX_STORED_RULE_TOGGLE_BLUEPRINTS);
    const stored = Object.keys(localStorage).filter((k) =>
      k.startsWith("blueprint.ruleToggles.v1:")
    );
    expect(stored.length).toBeLessThanOrEqual(MAX_STORED_RULE_TOGGLE_BLUEPRINTS);
  });

  it("stores nothing without a scope", () => {
    storeRuleToggles(undefined, serverDefinition());
    expect(localStorage.length).toBe(0);
  });

  describe("a tab whose view is out of date", () => {
    const graph = (x: boolean, y: boolean) => ({
      ruleGroups: [
        makeRuleGroup({ id: "g-x", enabled: x, rules: [] }),
        makeRuleGroup({ id: "g-y", enabled: y, rules: [] }),
      ],
      ruleBundles: [],
    });
    const stale = () => scope({ blueprintExternalId: "bp-stale" });

    it("writes only the switch it changed, so it cannot take back one another tab flipped", () => {
      rememberRuleToggles(stale(), graph(false, true));
      writeRuleToggles(stale(), { groups: { "g-x": false, "g-y": true }, bundles: {}, rules: {} });
      // Another tab turns X on.
      writeRuleToggles(stale(), { groups: { "g-x": true }, bundles: {}, rules: {} });

      // This tab still shows X off and flips Y.
      storeRuleToggles(stale(), graph(false, false));

      expect(readRuleToggles(stale())?.groups).toEqual({ "g-x": true, "g-y": false });
    });

    it("still writes a switch it flips back and forth", () => {
      rememberRuleToggles(stale(), graph(false, true));
      storeRuleToggles(stale(), graph(true, true));
      storeRuleToggles(stale(), graph(false, true));

      expect(readRuleToggles(stale())?.groups).toEqual({ "g-x": false, "g-y": true });
    });

    it("writes a group the tab did not know yet, and one the store lost", () => {
      rememberRuleToggles(stale(), graph(false, true));
      storeRuleToggles(stale(), {
        ...graph(false, true),
        ruleGroups: [...graph(false, true).ruleGroups, makeRuleGroup({ id: "g-z", rules: [] })],
      });
      expect(readRuleToggles(stale())?.groups).toEqual({ "g-x": false, "g-y": true, "g-z": true });

      localStorage.clear();
      storeRuleToggles(stale(), graph(false, true));
      expect(readRuleToggles(stale())?.groups).toEqual({ "g-x": false, "g-y": true });
    });

    it("writes the whole graph while the tab has not loaded a view of this blueprint", () => {
      storeRuleToggles(scope({ blueprintExternalId: "bp-fresh" }), graph(false, true));

      expect(readRuleToggles(scope({ blueprintExternalId: "bp-fresh" }))?.groups).toEqual({
        "g-x": false,
        "g-y": true,
      });
    });

    it("does not count a switch as written when the browser refused it", () => {
      rememberRuleToggles(stale(), graph(false, true));
      stubStore({ failWrite: () => true });
      storeRuleToggles(stale(), graph(true, true));
      vi.unstubAllGlobals();

      storeRuleToggles(stale(), graph(true, true));

      expect(readRuleToggles(stale())?.groups["g-x"]).toBe(true);
    });
  });

  it("snapshots groups, bundles and rules: on unless explicitly off", () => {
    const snapshot = snapshotRuleToggles({
      ruleGroups: [
        makeRuleGroup({ id: "g1", enabled: false, rules: [rule("r1", false), rule("r2")] }),
        makeRuleGroup({ id: "g2", rules: [] }),
      ],
      ruleBundles: [{ id: "b1", ruleGroupIds: [], enabled: false }],
    });

    expect(snapshot).toEqual({
      groups: { g1: false, g2: true },
      bundles: { b1: false },
      rules: { r1: false, r2: true },
    });
  });
});

describe("reopening a blueprint restores what the user left", () => {
  it("the first ever open starts with everything off, whatever the saved flags say", () => {
    const out = applyDefaultEnableToBlueprint(serverDefinition(), undefined, true, null);

    expect(Object.values(flagsOf(out).groups).every((on) => on === false)).toBe(true);
    expect(Object.values(flagsOf(out).rules).every((on) => on === false)).toBe(true);
    expect(Object.values(flagsOf(out).bundles).every((on) => on === false)).toBe(true);
  });

  it("restores the groups, rules and bundles that were on, and leaves the others off", () => {
    const stored = {
      groups: { "g-safety": true, "g-critical": true, "g-other": false },
      bundles: { "b-critical": true, "b-core": true },
      rules: { "r-safety-a": true, "r-safety-b": false, "r-critical": true, "r-other": true },
    };

    const out = applyDefaultEnableToBlueprint(serverDefinition(), undefined, true, stored);

    expect(flagsOf(out).groups).toEqual({ "g-safety": true, "g-critical": true, "g-other": false });
    expect(flagsOf(out).rules).toEqual({
      "r-safety-a": true,
      "r-safety-b": false,
      "r-critical": true,
      "r-other": true,
    });
    expect(flagsOf(out).bundles).toEqual({ "b-critical": true, "b-core": true });
  });

  it("reproduces the report: Critical Equipment bundle and Likelihood of Failure on, the rest off, after a reopen", () => {
    const live = applyDefaultEnableToBlueprint(serverDefinition(), undefined, true, {
      groups: { "g-safety": true, "g-critical": true },
      bundles: { "b-critical": true },
      rules: { "r-safety-a": true, "r-safety-b": true, "r-critical": true },
    });

    expect(live.ruleGroups?.find((g) => g.id === "g-safety")?.enabled).toBe(true);
    expect(live.ruleGroups?.find((g) => g.id === "g-critical")?.enabled).toBe(true);
    expect(live.ruleGroups?.find((g) => g.id === "g-other")?.enabled).toBe(false);
    expect(live.ruleBundles?.find((b) => b.id === "b-critical")?.enabled).toBe(true);
    // Core holds Likelihood of Failure, which is on: the bundle is on with it.
    expect(live.ruleBundles?.find((b) => b.id === "b-core")?.enabled).toBe(true);
  });

  it("a group, rule or bundle the stored state does not know starts off", () => {
    const out = applyDefaultEnableToBlueprint(serverDefinition(), undefined, true, {
      groups: { "g-safety": true },
      bundles: {},
      rules: { "r-safety-a": true },
    });

    expect(flagsOf(out).groups).toEqual({
      "g-safety": true,
      "g-critical": false,
      "g-other": false,
    });
    expect(flagsOf(out).rules["r-safety-b"]).toBe(false);
    expect(flagsOf(out).bundles["b-critical"]).toBe(false);
  });

  it("ids that no longer exist in the blueprint are ignored", () => {
    const out = applyDefaultEnableToBlueprint(serverDefinition(), undefined, true, {
      groups: { "g-safety": true, "g-deleted": true },
      bundles: { "b-deleted": true },
      rules: { "r-safety-a": true, "r-deleted": true },
    });

    expect(out.ruleGroups?.map((g) => g.id)).toEqual(["g-safety", "g-critical", "g-other"]);
    expect(out.ruleBundles?.map((b) => b.id)).toEqual(["b-critical", "b-core"]);
  });

  it("derives bundles and groups from what is restored (a group with every rule off is off)", () => {
    const out = applyDefaultEnableToBlueprint(serverDefinition(), undefined, true, {
      groups: { "g-safety": true, "g-critical": true, "g-other": true },
      bundles: { "b-critical": false, "b-core": false },
      rules: { "r-safety-a": false, "r-safety-b": false, "r-critical": true, "r-other": true },
    });

    expect(out.ruleGroups?.find((g) => g.id === "g-safety")?.enabled).toBe(false);
    expect(out.ruleBundles?.find((b) => b.id === "b-critical")?.enabled).toBe(true);
    expect(out.ruleBundles?.find((b) => b.id === "b-core")?.enabled).toBe(true);
  });

  it("a stored state with prototype-like ids does not leak into groups", () => {
    const def = makeBlueprintDefinition({
      externalId: "bp-1",
      ruleGroups: [makeRuleGroup({ id: "constructor", rules: [rule("toString")] })],
      ruleBundles: [],
    });

    const out = applyDefaultEnableToBlueprint(def, undefined, true, {
      groups: {},
      bundles: {},
      rules: {},
    });

    expect(out.ruleGroups?.[0]?.enabled).toBe(false);
  });

  it("a refetch of the same blueprint keeps what is on right now, whatever was stored or saved", () => {
    const live = applyDefaultEnableToBlueprint(serverDefinition(), undefined, true, {
      groups: { "g-safety": true },
      bundles: {},
      rules: { "r-safety-a": true, "r-safety-b": true },
    });
    const refetched = applyDefaultEnableToBlueprint(serverDefinition(), live, false, {
      groups: { "g-safety": false },
      bundles: {},
      rules: {},
    });

    expect(refetched.ruleGroups?.find((g) => g.id === "g-safety")?.enabled).toBe(true);
    expect(refetched.ruleGroups?.find((g) => g.id === "g-critical")?.enabled).toBe(false);
  });

  it("a group Recoil does not hold yet takes the stored state before the saved flag", () => {
    const definition = serverDefinition();
    const live = { ...definition, ruleGroups: [], ruleBundles: [] };

    const out = applyDefaultEnableToBlueprint(definition, live, false, {
      groups: { "g-safety": false, "g-critical": true },
      bundles: {},
      rules: { "r-safety-a": true, "r-critical": true },
    });

    expect(out.ruleGroups?.find((g) => g.id === "g-safety")?.enabled).toBe(false);
    expect(out.ruleGroups?.find((g) => g.id === "g-critical")?.enabled).toBe(true);
  });

  it("a refetch never flips a switch back to the state of an older structural snapshot", () => {
    const recoil = {
      ...serverDefinition(),
      ruleGroups: serverDefinition().ruleGroups?.map((g) => ({ ...g, enabled: false })),
    };
    const snapshotBeforeToggle = serverDefinition();
    const snapshotWithNewGroup = {
      ...serverDefinition(),
      ruleGroups: [
        ...(serverDefinition().ruleGroups ?? []),
        makeRuleGroup({ id: "g-new", name: "New", enabled: true, rules: [rule("r-new", true)] }),
      ],
    };

    const live = mergeLiveRuleToggleSource(recoil, snapshotBeforeToggle, snapshotWithNewGroup);

    // Recoil's switches win; only the group Recoil lacks comes from the snapshot, on as created.
    expect(live?.ruleGroups?.find((g) => g.id === "g-safety")?.enabled).toBe(false);
    expect(live?.ruleGroups?.find((g) => g.id === "g-new")?.enabled).toBe(true);
    expect(live?.ruleGroups).toHaveLength(4);
  });

  it("restored groups need no extra shape assignments: the load already gave them (nothing to save)", () => {
    const saved = makeBlueprintDefinition({
      externalId: "bp-1",
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "chip", type: "RECT", coreTimeseriesExternalId: "ts-1", name: "drawing" },
          children: [],
        },
        {
          className: "Rect",
          attrs: {
            id: "drawn",
            type: "RECT",
            name: "drawing",
            userGenerated: true,
            manualLink: "asset",
            coreAssetExternalId: "asset-1",
          },
          children: [],
        },
      ] as never,
      ruleGroups: [
        makeRuleGroup({
          id: "g-ts",
          name: "TS group",
          tags: ["ts-1"],
          rules: [
            makeRule({
              id: "r-ts",
              expression: "latest_value > 1",
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "latest_value",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
        makeRuleGroup({
          id: "g-asset",
          name: "Asset group",
          rules: [
            makeRule({
              id: "r-asset",
              expression: "criticalRisk > 5",
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      ruleBundles: [],
      shapeRuleGroups: {},
    });
    // What the load does before the page applies the definition: scope (tags) decides every
    // linked shape's groups. The untagged asset group applies to every asset shape, not to chips.
    const scoped = applyRuleScope(saved, undefined);
    const loaded: BlueprintDefinition = {
      ...saved,
      ruleGroups: scoped.ruleGroups,
      shapeRuleGroups: scoped.shapeRuleGroups,
    };
    expect(loaded.shapeRuleGroups).toEqual({ chip: ["g-ts"], drawn: ["g-asset"] });

    const restored = applyDefaultEnableToBlueprint(loaded, undefined, true, {
      groups: { "g-ts": true, "g-asset": true },
      bundles: {},
      rules: { "r-ts": true, "r-asset": true },
    });

    // Restoring (or flipping) switches never changes assignments: deriving again changes nothing.
    expect(restored.shapeRuleGroups).toEqual(loaded.shapeRuleGroups);
    expect(deriveShapeRuleGroups(restored, undefined)).toBe(restored.shapeRuleGroups);
    const allOff = applyDefaultEnableToBlueprint(loaded, undefined, true, null);
    expect(deriveShapeRuleGroups(allOff, undefined)).toBe(allOff.shapeRuleGroups);
    expect(allOff.shapeRuleGroups).toEqual(loaded.shapeRuleGroups);
  });
});

describe("a toggle is view state: it is never saved and never an edit", () => {
  it("ignores flag-only changes, but not a rule's content or an assignment", () => {
    const before = serverDefinition();
    const flipped: BlueprintDefinition = {
      ...before,
      ruleGroups: before.ruleGroups?.map((g) => ({
        ...g,
        enabled: !g.enabled,
        rules: g.rules.map((r) => ({ ...r, enabled: !r.enabled })),
      })),
      ruleBundles: before.ruleBundles?.map((b) => ({ ...b, enabled: !b.enabled })),
    };
    expect(isToggleOnlyChange(before, flipped)).toBe(true);

    expect(isToggleOnlyChange(before, { ...flipped, shapeRuleGroups: { s: ["g-safety"] } })).toBe(
      false
    );
    expect(isToggleOnlyChange(before, { ...flipped, name: "Renamed" })).toBe(false);
    expect(
      isToggleOnlyChange(before, {
        ...flipped,
        ruleGroups: flipped.ruleGroups?.map((g, i) =>
          i === 0 ? { ...g, rules: g.rules.map((r) => ({ ...r, expression: "changed" })) } : g
        ),
      })
    ).toBe(false);
    expect(
      isToggleOnlyChange(before, {
        ...flipped,
        ruleBundles: flipped.ruleBundles?.map((b, i) => (i === 0 ? { ...b, ruleGroupIds: [] } : b)),
      })
    ).toBe(false);
  });

  describe("what DMS is asked to write", () => {
    let fake: FakeDms;
    const withSwitches = (on: boolean): BlueprintDefinition => {
      const base = richBlueprint();
      const groups: RuleGroup[] = (base.ruleGroups ?? []).map((g) => ({
        ...g,
        enabled: on,
        rules: g.rules.map((r) => ({ ...r, enabled: on })),
      }));
      const bundles: RuleBundle[] = [
        { id: "bundle-1", name: "Bundle", ruleGroupIds: groups.map((g) => g.id), enabled: on },
      ];
      return { ...base, ruleGroups: groups, ruleBundles: bundles };
    };
    const propsOfView = (viewExternalId: string) =>
      fake
        .upsertedItems()
        .flatMap((i) => i.sources ?? [])
        .filter((s) => s.source.externalId === viewExternalId)
        .map((s) => s.properties as Record<string, unknown>);

    beforeEach(() => {
      fake = new FakeDms();
    });

    it("writes no `enabled` on rule group and bundle configs, and no on/off flag on rules", async () => {
      await makeService(fake).save(withSwitches(false), { userEdit: true });

      const configs = [
        ...propsOfView("BlueprintRuleGroupConfig"),
        ...propsOfView("BlueprintRuleBundleConfig"),
      ];
      expect(configs.length).toBeGreaterThan(0);
      for (const config of configs)
        expect(config, JSON.stringify(config)).not.toHaveProperty("enabled");
      for (const props of propsOfView("BlueprintRule")) {
        expect(JSON.stringify(props.metadata ?? {})).not.toContain("ruleEnabled");
      }
    });

    it("flipping groups, bundles and rules makes nothing dirty: the next save writes nothing", async () => {
      const service = makeService(fake);
      await service.save(withSwitches(false), { userEdit: true });
      const { definition } = await service.load(BP);
      const flipped: BlueprintDefinition = {
        ...definition,
        ruleGroups: definition.ruleGroups?.map((g) => ({
          ...g,
          enabled: g.enabled === false,
          rules: g.rules.map((r) => ({ ...r, enabled: r.enabled === false })),
        })),
        ruleBundles: definition.ruleBundles?.map((b) => ({ ...b, enabled: b.enabled === false })),
      };
      fake.resetLogs();

      await service.save(flipped);

      expect(fake.upsertedBlueprintItems()).toEqual([]);
      expect(fake.deletes).toEqual([]);
    });

    it("a rule that is saved while switched off carries no flag either", async () => {
      const def = withSwitches(true);
      const off: BlueprintDefinition = {
        ...def,
        ruleGroups: def.ruleGroups?.map((g) => ({
          ...g,
          rules: g.rules.map((r) => ({ ...r, enabled: false, metadata: { basis: "manual" } })),
        })),
      };
      await makeService(fake).save(off, { userEdit: true });

      for (const props of propsOfView("BlueprintRule")) {
        expect(props.metadata).toEqual({ basis: "manual" });
      }
    });

    it("an assignment a toggle added is an edit and is written", async () => {
      const service = makeService(fake);
      const def = withSwitches(false);
      await service.save(def, { userEdit: true });
      fake.resetLogs();

      await service.save(
        {
          ...withSwitches(true),
          shapeRuleGroups: { ...def.shapeRuleGroups, "draw-plain": ["rg-1"] },
        },
        { userEdit: true }
      );

      expect(
        fake
          .edges("shape.hasRuleGroup")
          .some((e) => e.startNode?.externalId?.endsWith("draw-plain"))
      ).toBe(true);
    });
  });
});

describe("what is painted at open follows the restored switches", () => {
  const TS = "SITE_A.L4.CO.CDS7L840";
  const ANNOTATION = "ann-1";
  const CHIP = "chip-1";
  const RED = "#ef4444";
  const GREEN = "#22c55e";

  function serverFile(): BlueprintDefinition {
    return makeBlueprintDefinition({
      externalId: "bp-paint",
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: ANNOTATION,
            coreAssetExternalId: "asset-1",
            coreAssetName: "Pump A",
            coreAssetSpace: "cdf_cdm",
          },
          children: [],
        },
        {
          className: "Rect",
          attrs: {
            id: CHIP,
            type: "RECT",
            name: "drawing",
            coreTimeseriesExternalId: TS,
            coreTimeseriesSpace: "cdf_cdm",
          },
          children: [],
        },
      ] as never,
      shapeRuleGroups: { [ANNOTATION]: ["g-safety"], [CHIP]: ["g-critical"] },
      ruleGroups: [
        makeRuleGroup({
          id: "g-safety",
          name: "Likelihood of Failure",
          enabled: true,
          rules: [
            makeRule({
              id: "r-safety",
              enabled: true,
              expression: "criticalRisk > 5",
              output: { fill: RED },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
        makeRuleGroup({
          id: "g-critical",
          name: "Critical Equipment",
          enabled: true,
          tags: [TS],
          rules: [
            makeRule({
              id: "r-critical",
              enabled: true,
              expression: "latest_value > 85",
              output: { fill: GREEN },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "latest_value",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      ruleBundles: [
        {
          id: "b-critical",
          name: "Critical Equipment - Unit A - PS7",
          ruleGroupIds: ["g-critical"],
          enabled: true,
        },
      ],
    });
  }

  const RESTORED = {
    groups: { "g-safety": true, "g-critical": true },
    bundles: { "b-critical": true },
    rules: { "r-safety": true, "r-critical": true },
  };

  beforeEach(() => {
    vi.clearAllMocks();
    pendingRuleGraphSnapshotRef.current = null;
    collectAssetDrawingShapeKeysFromStage.mockReturnValue([]);
    collectDiagramAnnotationDrawingShapeKeysFromStage.mockReturnValue([]);
    enrichShapeLinkedRefFromKonvaStage.mockReturnValue(0);
    hydrateRelationRefsFromQueryCache.mockReturnValue(false);
    retrieveAssets.mockResolvedValue([{ externalId: "asset-1", properties: { criticalRisk: 9 } }]);
    retrieveTimeSeries.mockResolvedValue([]);
    resolveAssetInstanceSpacesViaViewList.mockResolvedValue(new Map([["asset-1", "cdf_cdm"]]));
    resolveAssetInstanceSpacesAcrossCandidateViews.mockImplementation(async (sdk, ids, views) => {
      if (views.length === 0 || ids.length === 0) return new Map();
      return resolveAssetInstanceSpacesViaViewList(sdk, ids, views[0]);
    });
  });

  /** The shapes of the page, and the canvas paint of every pass in the order Blueprint applies it. */
  function runOpen(openAs: BlueprintDefinition) {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: { cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9, name: "Pump A" } } },
        },
      ],
    });
    // The chip's series answers by its node (the SDK boundary of readLatestDatapoints).
    client.datapoints.retrieveLatest = vi
      .fn()
      .mockImplementation(
        async (items: Array<{ instanceId?: { space: string; externalId: string } }>) =>
          items
            .filter((item) => item.instanceId?.externalId === TS)
            .map((item) => ({
              instanceId: item.instanceId,
              isString: false,
              datapoints: [{ timestamp: new Date(), value: 90 }],
            }))
      ) as never;
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const layer = new Konva.Layer();
    const nodes = new Map<string, Konva.Rect>(
      [ANNOTATION, CHIP].map((id) => {
        const rect = new Konva.Rect({
          id,
          type: "RECT",
          name: "drawing",
          userGenerated: true,
          width: 40,
          height: 20,
          fill: "transparent",
          ...(id === CHIP ? { coreTimeseriesExternalId: TS } : {}),
        });
        layer.add(rect);
        return [id, rect];
      })
    );
    const sigCache = new Map<string, string>();
    const batches: Array<Record<string, RuleOutput[]>> = [];
    const onBatchSuccess = vi.fn(
      (
        outputs: Record<string, RuleOutput[]>,
        scheduleSidebarPublish?: () => void,
        _bindings?: unknown,
        options?: {
          forceRepaint?: boolean;
          runPassSource?: string;
          evaluatedKeys?: Set<string>;
          fullPass?: boolean;
        }
      ) => {
        batches.push(outputs);
        // What `applyCanvasUpdatesBatched` does with a pass.
        const plan = planCanvasPass({
          outputs,
          sigCache,
          paintedNodeGone: () => false,
          runPassSource: options?.runPassSource,
          forceRepaint: options?.forceRepaint,
          evaluatedKeys: options?.evaluatedKeys,
          fullPass: options?.fullPass,
          msSinceToggle: Number.POSITIVE_INFINITY,
          toggleWindowMs: 10_000,
        });
        for (const [key, shapeOutputs] of Object.entries(plan.changedOutputs)) {
          const node = nodes.get(key);
          if (node) {
            applyRuleOutputToShape(
              node,
              key,
              shapeOutputs,
              {},
              { forceClear: plan.clearKeys.has(key) }
            );
          }
        }
        for (const [key, sig] of plan.pendingSigUpdates) sigCache.set(key, sig);
        if (scheduleSidebarPublish) setTimeout(scheduleSidebarPublish, 0);
      }
    );
    const hook = renderHookWithProviders(
      ({ bp }: { bp: BlueprintDefinition }) => {
        const query = useRuleGroupEvaluation(
          bp,
          undefined,
          undefined,
          true,
          onBatchSuccess,
          { current: 0 },
          { current: 0 }
        );
        return { query, rows: useRecoilValue(latestRuleEvaluationAtom) };
      },
      { mockClient: client, initialProps: { bp: openAs } }
    );
    const fills = () => ({
      annotation: nodes.get(ANNOTATION)?.attrs.fill as string,
      chipFired: batches.some((b) =>
        b[CHIP]?.some((o) => o.id === "g-critical" && o.fill === GREEN)
      ),
    });
    const settle = async () => {
      await waitFor(() => expect(hook.result.current.query.isSuccess).toBe(true), {
        timeout: 20_000,
      });
      await act(async () => {
        await new Promise((r) => setTimeout(r, 400));
      });
    };
    return { hook, fills, settle, batches, nodes };
  }

  it("paints the annotation boxes and the time series chip as the restored switches say", async () => {
    const restored = applyDefaultEnableToBlueprint(serverFile(), undefined, true, RESTORED);
    const open = runOpen(restored);
    await open.settle();

    expect(open.fills().annotation).not.toBe("transparent");
    expect(open.fills().chipFired).toBe(true);
  }, 60_000);

  it("a first ever open paints nothing, although the saved flags say on", async () => {
    const firstOpen = applyDefaultEnableToBlueprint(serverFile(), undefined, true, null);
    const open = runOpen(firstOpen);
    await open.settle();

    expect(open.fills().annotation).toBe("transparent");
    expect(open.fills().chipFired).toBe(false);
  }, 60_000);

  it("turning the Critical Equipment bundle off and on leaves the paint of Likelihood of Failure alone", async () => {
    const restored = applyDefaultEnableToBlueprint(serverFile(), undefined, true, RESTORED);
    const open = runOpen(restored);
    await open.settle();
    const painted = open.fills().annotation;
    expect(painted).not.toBe("transparent");

    const toggle = (on: boolean): BlueprintDefinition => {
      const groups = (restored.ruleGroups ?? []).map((g) =>
        g.id === "g-critical"
          ? { ...g, enabled: on, rules: g.rules.map((r) => ({ ...r, enabled: on })) }
          : g
      );
      const reconciled = reconcileToggleHierarchy(groups, restored.ruleBundles ?? []);
      return {
        ...restored,
        ruleGroups: reconciled.ruleGroups,
        ruleBundles: reconciled.ruleBundles,
      };
    };
    for (const on of [false, true]) {
      const next = toggle(on);
      act(() => {
        document.dispatchEvent(
          new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
            detail: {
              sig: computeRuleEnabledSig(next.ruleGroups, next.ruleBundles),
              blueprint: next,
              source: "persist-toggle",
            },
          })
        );
      });
      open.hook.rerender({ bp: next });
      await act(async () => {
        await new Promise((r) => setTimeout(r, 400));
      });
      expect(open.fills().annotation, `Critical Equipment ${on ? "on" : "off"}`).toBe(painted);
    }
  }, 60_000);
});
