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
import type { BlueprintDefinition, RuleBundle, RuleGroup } from "@/Blueprint/typings";
import {
  readRuleToggles,
  rememberRuleToggles,
  ruleToggleStorageKey,
  storeRuleToggles,
  writeRuleToggles,
} from "@/Blueprint/utils/rule-toggle-storage";
import { isToggleOnlyChange } from "@/Blueprint/utils/rule-toggle-utils";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import { FakeDms } from "@/test-utils/fake-dms";
import { BP, makeService, richBlueprint } from "@/test-utils/save-fixtures";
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
