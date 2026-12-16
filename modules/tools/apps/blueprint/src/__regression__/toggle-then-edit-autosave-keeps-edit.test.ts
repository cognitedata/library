/**
 * REGRESSION: after flipping a rule switch, the next autosave could write a rule graph that was
 * older than the blueprint on screen. A link made to a shape after the toggle lost its rule-group
 * assignment, and a rule group or bundle added outside the drawer (the Blueprint agent) vanished
 * from DMS on the next autosave.
 *
 * Root cause: every rule-state pass remembered its blueprint in a module-level ref
 * (pendingEvalBlueprintRef) that was never released, and the save base replaced Recoil's
 * ruleGroups, ruleBundles and shapeRuleGroups wholesale with that older copy.
 * LOCK: Recoil is the base of a save. A drawer snapshot only adds the structure Recoil does not
 * hold yet; it never takes anything away from it.
 */
import { latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import {
  SCHEDULE_RULE_STATE_EVAL_EVENT,
  computeRuleEnabledSig,
  useRuleGroupEvaluation,
} from "@/Blueprint/Blueprint/useRuleGroupEvaluation";
import {
  mirrorToggledGraphOntoPending,
  pendingRuleGraphSnapshotRef,
  withPendingRuleGraphForSave,
} from "@/Blueprint/state";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { createMockCogniteClient, renderHookWithProviders } from "@/test-utils";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import * as appSdk from "@cognite/app-sdk/react";
import { act, waitFor } from "@testing-library/react";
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

// Consumed via direct hook import; stubbed so test controls the Cognite client instance.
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

// Static helper functions have no injection seam; stubbed so test controls asset and time series data.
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

const KEY = "bp-autosave-1";

const assetGroup = makeRuleGroup({
  id: "rg-asset",
  name: "Asset Risk",
  enabled: true,
  rules: [makeRule({ id: "r1", expression: "criticalRisk > 5", output: { fill: "#ef4444" } })],
});
const tsGroup = makeRuleGroup({
  id: "rg-ts",
  name: "Above max",
  enabled: true,
  rules: [makeRule({ id: "ts-r1", expression: "latest_value > 85", output: { fill: "#22c55e" } })],
});

function blueprint(overrides: Partial<BlueprintDefinition> = {}): BlueprintDefinition {
  return makeBlueprintDefinition({
    externalId: KEY,
    ruleGroups: [assetGroup, tsGroup],
    ruleBundles: [],
    shapeRuleGroups: { "shape-asset": ["rg-asset"] },
    ...overrides,
  });
}

/** Flips a switch the way the drawer does: Recoil first, then the rule-state pass is scheduled. */
function toggleGroupOff(recoil: BlueprintDefinition): BlueprintDefinition {
  const toggled: BlueprintDefinition = {
    ...recoil,
    ruleGroups: (recoil.ruleGroups ?? []).map((g) =>
      g.id === "rg-asset" ? { ...g, enabled: false } : g
    ),
  };
  mirrorToggledGraphOntoPending(toggled);
  document.dispatchEvent(
    new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
      detail: {
        sig: computeRuleEnabledSig(toggled.ruleGroups, toggled.ruleBundles),
        blueprint: toggled,
        source: "persist-toggle",
      },
    })
  );
  return toggled;
}

describe("an autosave after a rule toggle keeps what was edited since", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    pendingRuleGraphSnapshotRef.current = null;
    collectAssetDrawingShapeKeysFromStage.mockReturnValue([]);
    collectDiagramAnnotationDrawingShapeKeysFromStage.mockReturnValue([]);
    enrichShapeLinkedRefFromKonvaStage.mockReturnValue(0);
    hydrateRelationRefsFromQueryCache.mockReturnValue(false);
    retrieveAssets.mockResolvedValue([]);
    retrieveTimeSeries.mockResolvedValue([]);
    resolveAssetInstanceSpacesViaViewList.mockResolvedValue(new Map());
    resolveAssetInstanceSpacesAcrossCandidateViews.mockResolvedValue(new Map());
  });

  afterEach(() => {
    pendingRuleGraphSnapshotRef.current = null;
  });

  /** The real evaluation hook, so its own bookkeeping of a pass is part of the scenario. */
  const mountHook = async (initial: BlueprintDefinition) => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({ items: [] });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);
    const hook = renderHookWithProviders(
      ({ bp }: { bp: BlueprintDefinition }) => {
        const query = useRuleGroupEvaluation(
          bp,
          undefined,
          undefined,
          true,
          vi.fn(),
          { current: 0 },
          { current: 0 }
        );
        return { query, rows: useRecoilValue(latestRuleEvaluationAtom) };
      },
      { mockClient: client, initialProps: { bp: initial } }
    );
    await waitFor(() => expect(hook.result.current.query.isSuccess).toBe(true), {
      timeout: 20_000,
    });
    return hook;
  };

  it("keeps a link made after the toggle", async () => {
    const hook = await mountHook(blueprint());

    let recoil = blueprint();
    act(() => {
      recoil = toggleGroupOff(recoil);
    });
    hook.rerender({ bp: recoil });
    // The user links a shape to a time series: only Recoil learns of the assignment.
    recoil = { ...recoil, shapeRuleGroups: { ...recoil.shapeRuleGroups, "drawn-1": ["rg-ts"] } };
    hook.rerender({ bp: recoil });

    const base = withPendingRuleGraphForSave(recoil, KEY);

    expect(base.shapeRuleGroups).toEqual({ "shape-asset": ["rg-asset"], "drawn-1": ["rg-ts"] });
    expect(base.ruleGroups?.find((g) => g.id === "rg-asset")?.enabled).toBe(false);
  }, 60_000);

  it("keeps a rule group and a bundle the agent created after a drawer change and a toggle", async () => {
    const hook = await mountHook(blueprint());

    // A drawer change (new bundle) is saved and in Recoil; its snapshot is still around.
    const structural = blueprint({
      ruleBundles: [{ id: "b-new", name: "New", ruleGroupIds: ["rg-ts"], enabled: true }] as never,
    });
    pendingRuleGraphSnapshotRef.current = structural;
    let recoil = structural;
    hook.rerender({ bp: recoil });
    act(() => {
      recoil = toggleGroupOff(recoil);
    });
    hook.rerender({ bp: recoil });
    // The agent adds a group and a bundle: they reach Recoil, not the drawer.
    const created = makeRuleGroup({ id: "rg-agent", name: "Agent group", enabled: true });
    recoil = {
      ...recoil,
      ruleGroups: [...(recoil.ruleGroups ?? []), created],
      ruleBundles: [
        ...(recoil.ruleBundles ?? []),
        { id: "b-agent", name: "Agent bundle", ruleGroupIds: ["rg-agent"] },
      ],
    } as BlueprintDefinition;
    hook.rerender({ bp: recoil });

    const base = withPendingRuleGraphForSave(recoil, KEY);

    expect(base.ruleGroups?.map((g) => g.id)).toEqual(["rg-asset", "rg-ts", "rg-agent"]);
    expect(base.ruleBundles?.map((b) => b.id)).toEqual(["b-new", "b-agent"]);
    expect(base.ruleGroups?.find((g) => g.id === "rg-asset")?.enabled).toBe(false);
  }, 60_000);

  it("keeps a link made after a drawer structural change reached Recoil", async () => {
    const hook = await mountHook(blueprint());

    // A drawer change (new bundle) is waiting for Recoil, then Recoil takes it over.
    const structural = blueprint({
      ruleBundles: [{ id: "b-new", name: "New", ruleGroupIds: ["rg-ts"], enabled: true }] as never,
    });
    pendingRuleGraphSnapshotRef.current = structural;
    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: {
            sig: computeRuleEnabledSig(structural.ruleGroups, structural.ruleBundles),
            blueprint: structural,
            source: "persist",
          },
        })
      );
    });
    let recoil = structural;
    hook.rerender({ bp: recoil });
    recoil = { ...recoil, shapeRuleGroups: { ...recoil.shapeRuleGroups, "drawn-1": ["rg-ts"] } };
    hook.rerender({ bp: recoil });

    const base = withPendingRuleGraphForSave(recoil, KEY);

    expect(base.shapeRuleGroups).toEqual({ "shape-asset": ["rg-asset"], "drawn-1": ["rg-ts"] });
    expect(base.ruleBundles?.map((b) => b.id)).toEqual(["b-new"]);
  }, 60_000);

  it("still saves a drawer structural change Recoil has not caught up with", async () => {
    const hook = await mountHook(blueprint());

    const created = makeRuleGroup({ id: "rg-new", name: "New group", enabled: true });
    const structural = blueprint({
      ruleGroups: [assetGroup, tsGroup, created],
      ruleBundles: [{ id: "b-new", name: "New", ruleGroupIds: ["rg-new"], enabled: true }] as never,
    });
    pendingRuleGraphSnapshotRef.current = structural;
    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: {
            sig: computeRuleEnabledSig(structural.ruleGroups, structural.ruleBundles),
            blueprint: structural,
            source: "persist",
          },
        })
      );
    });
    // Recoil still holds the blueprint from before the change.
    const recoil = blueprint();
    hook.rerender({ bp: recoil });

    const base = withPendingRuleGraphForSave(recoil, KEY);

    expect(base.ruleGroups?.map((g) => g.id)).toEqual(["rg-asset", "rg-ts", "rg-new"]);
    expect(base.ruleBundles?.map((b) => b.id)).toEqual(["b-new"]);
  }, 60_000);
});
