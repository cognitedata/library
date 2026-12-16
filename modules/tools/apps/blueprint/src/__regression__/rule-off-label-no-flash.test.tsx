/**
 * REGRESSION: the Inspector's rule list said "Turned off. Switch it on in the Rules tab" for a
 * group that was ON, for about four seconds after a shape was linked to an asset.
 *
 * Root cause: a switch in the Rules tab only updated the drawer's own copies of the on/off state
 * (pending overrides, a pending snapshot) and left Recoil's blueprint alone until a later save and
 * refetch brought it up to date. The Inspector hands `BaseRuleControl` the groups and bundles of
 * that lagging Recoil blueprint, and a link writes the blueprint (with its stale flags) again, so
 * the list kept calling the group off.
 *
 * LOCK: a toggle updates Recoil's blueprint in the same render; `BaseRuleControl` decides "off"
 * with `isRuleGroupEffectivelyOff` on that blueprint, whatever groups its props carry.
 */
import { BaseRuleControl } from "@/Blueprint/Blueprint/RuleControl/RuleControl";
import { ruleEvaluationFetchingAtom } from "@/Blueprint/Blueprint/state";
import { RuleGroupsDrawer } from "@/Blueprint/RuleGroupDrawer/RuleGroupsDrawer";
import { ServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import { activeBlueprintAtom, pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { RecoilRoot, useRecoilState, useRecoilValue } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// Consumed via direct hook import; stubbed so no save runs and no provider tree is needed.
vi.mock("@/Blueprint/hooks/useMutation/useSaveBlueprintMutation", () => ({
  default: () => ({ mutate: vi.fn(), isPending: false }),
}));

// Consumed via direct hook import; stubbed to provide test app configuration without providers.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({
    application: {},
    config: {},
    accessControl: { superuserGroupIds: [], editorGroupIds: [] },
    isLoading: false,
    canEdit: false,
    setConfig: vi.fn(),
    setAccessControl: vi.fn(),
  }),
}));

// Consumed via direct hook import; stubbed so the drawer needs no selected shape.
vi.mock("@/Blueprint/hooks/useSelectedShapeForRules", () => ({
  useSelectedShapeForRules: () => undefined,
}));

// Consumed via direct hook import; stubbed to supply an empty canvas ref without a provider tree.
vi.mock("@/Blueprint/providers/BlueprintContextProvider", () => ({
  useBlueprintContext: () => ({ ornateViewer: { current: null } }),
}));

const SHAPE = "annotation-1";
const OFF_TEXT = "Turned off. Switch it on in the Rules tab";

function openBlueprint(): BlueprintDefinition {
  return makeBlueprintDefinition({
    externalId: "bp-no-flash",
    ruleGroups: [
      makeRuleGroup({
        id: "rg-safety",
        name: "Likelihood of Failure",
        enabled: false,
        rules: [makeRule({ id: "rule-safety", enabled: false, expression: "likelihood = 'A'" })],
      }),
    ],
    ruleBundles: [],
    shapeRuleGroups: { [SHAPE]: ["rg-safety"] },
  });
}

/** What the Inspector does: hands the rule list the groups and bundles of the active blueprint. */
function InspectorRules() {
  const blueprint = useRecoilValue(activeBlueprintAtom);
  return (
    <BaseRuleControl
      shapeKey={SHAPE}
      shapeRuleGroupIds={blueprint?.shapeRuleGroups?.[SHAPE] ?? []}
      ruleGroups={blueprint?.ruleGroups}
      ruleBundles={blueprint?.ruleBundles}
    />
  );
}

/** What linking a shape does in the Inspector: writes the blueprint with the shape's groups. */
function LinkButton() {
  const [blueprint, setBlueprint] = useRecoilState(activeBlueprintAtom);
  return (
    <button
      type="button"
      onClick={() =>
        blueprint &&
        setBlueprint({
          ...blueprint,
          shapeRuleGroups: { ...blueprint.shapeRuleGroups, linked: ["rg-safety"] },
        })
      }
    >
      Link shape
    </button>
  );
}

function renderTabs(blueprint: BlueprintDefinition) {
  const qc = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  return render(
    <QueryClientProvider client={qc}>
      <RecoilRoot
        initializeState={({ set }) => {
          set(activeBlueprintAtom, blueprint);
          set(ruleEvaluationFetchingAtom, false);
        }}
      >
        <ServiceContext.Provider
          value={{
            client: createMockCogniteClient({ project: "proj" }),
            user: { uid: "u-1", email: "u@test.com", role: "editor" },
            blueprintService: {
              getAccessRights: vi.fn().mockReturnValue("WRITE"),
            } as unknown as IBlueprintService,
            dmsService: BlueprintDMSService,
          }}
        >
          <RuleGroupsDrawer />
          <InspectorRules />
          <LinkButton />
        </ServiceContext.Provider>
      </RecoilRoot>
    </QueryClientProvider>
  );
}

describe("Inspector rule list never calls a group that is on 'turned off'", () => {
  beforeEach(() => {
    localStorage.clear();
    pendingRuleGraphSnapshotRef.current = null;
  });
  afterEach(() => {
    cleanup();
    pendingRuleGraphSnapshotRef.current = null;
  });

  it("says turned off for a group that is off, and stops as soon as its switch is flipped", () => {
    renderTabs(openBlueprint());
    expect(screen.getByText(OFF_TEXT)).toBeInTheDocument();

    fireEvent.click(screen.getByLabelText("Show rule group"));

    expect(screen.queryByText(OFF_TEXT)).not.toBeInTheDocument();
    expect(screen.getByText("Awaiting evaluation...")).toBeInTheDocument();
  });

  it("stays on while a link rewrites the blueprint right after the switch was flipped", () => {
    renderTabs(openBlueprint());
    fireEvent.click(screen.getByLabelText("Show rule group"));

    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Link shape" }));
    });

    expect(screen.queryByText(OFF_TEXT)).not.toBeInTheDocument();
    expect(screen.getByText("Awaiting evaluation...")).toBeInTheDocument();
  });

  it("goes back to turned off when the switch is flipped off again", () => {
    renderTabs(openBlueprint());
    fireEvent.click(screen.getByLabelText("Show rule group"));
    fireEvent.click(screen.getByLabelText("Hide rule group"));

    expect(screen.getByText(OFF_TEXT)).toBeInTheDocument();
  });

  it("reads the open blueprint, not the groups its props carry (a prop copy can be stale)", () => {
    const blueprint = makeBlueprintDefinition({
      externalId: "bp-no-flash",
      ruleGroups: [
        makeRuleGroup({ id: "rg-safety", name: "Likelihood of Failure", enabled: true }),
      ],
      ruleBundles: [],
    });
    const staleGroups = [
      makeRuleGroup({ id: "rg-safety", name: "Likelihood of Failure", enabled: false }),
    ];
    render(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <BaseRuleControl
          shapeKey={SHAPE}
          shapeRuleGroupIds={["rg-safety"]}
          ruleGroups={staleGroups}
        />
      </RecoilRoot>
    );

    expect(screen.queryByText(OFF_TEXT)).not.toBeInTheDocument();
    expect(screen.getByText("Awaiting evaluation...")).toBeInTheDocument();
  });

  it("says turned off when every bundle holding the group is off, from the open blueprint", () => {
    const blueprint = makeBlueprintDefinition({
      externalId: "bp-no-flash",
      ruleGroups: [
        makeRuleGroup({ id: "rg-safety", name: "Likelihood of Failure", enabled: true }),
      ],
      ruleBundles: [{ id: "b1", name: "Core", ruleGroupIds: ["rg-safety"], enabled: false }],
    });
    render(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <BaseRuleControl
          shapeKey={SHAPE}
          shapeRuleGroupIds={["rg-safety"]}
          ruleGroups={[
            makeRuleGroup({ id: "rg-safety", name: "Likelihood of Failure", enabled: true }),
          ]}
        />
      </RecoilRoot>
    );

    expect(screen.getByText(OFF_TEXT)).toBeInTheDocument();
  });
});
