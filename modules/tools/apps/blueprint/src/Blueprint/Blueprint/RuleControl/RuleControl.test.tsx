import {
  BaseRuleControl,
  NO_APPLICABLE_GROUP_TEXT,
} from "@/Blueprint/Blueprint/RuleControl/RuleControl";
import { LAST_RESOURCE_REASON } from "@/Blueprint/Blueprint/RuleControl/shape-rule-scope";
import { latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import {
  type RuleScopeEdit,
  registerRuleScopeEditor,
} from "@/Blueprint/RuleGroupDrawer/rule-scope-bridge";
import { LIBRARY_SCOPE_REASON } from "@/Blueprint/components/RuleGroupScopeEditor/scope-draft";
import { activeBlueprintAtom } from "@/Blueprint/state";
import type { PropertyBinding, RuleGroup } from "@/Blueprint/typings";
import { selectedShapesAtom } from "@/ornate/state";
import { makeRuleGroup, makeRuleOutput } from "@/test-utils/factories";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { act } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type Konva from "konva";
import { type ComponentProps, Profiler } from "react";
import { RecoilRoot, useSetRecoilState } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const { mockIsSuperUser, viewKinds } = vi.hoisted(() => ({
  mockIsSuperUser: vi.fn(() => false),
  viewKinds: {
    current: new Map([
      ["sp:Pump/v1", "asset"],
      ["cdf_cdm:CogniteTimeSeries/v1", "timeseries"],
    ]) as Map<string, "asset" | "timeseries"> | undefined,
  },
}));

// Role and view kinds come from CDF; the scope actions only need their answers.
vi.mock("@/Blueprint/hooks/useIsSuperUser", () => ({ useIsSuperUser: () => mockIsSuperUser() }));
vi.mock("@/Blueprint/hooks/useQuery/useRuleViewKinds", () => ({
  useRuleViewKinds: () => viewKinds.current,
}));

const ruleGroup = makeRuleGroup({ id: "rg-1", name: "Pressure rules" });

function renderControl(
  props: Partial<ComponentProps<typeof BaseRuleControl>> = {},
  evaluation?: Array<{
    shapeKey: string;
    output: ReturnType<typeof makeRuleOutput>[];
    errors: string[];
  }>
) {
  return renderWithProviders(
    <RecoilRoot
      initializeState={({ set }) => {
        if (evaluation) set(latestRuleEvaluationAtom, evaluation);
      }}
    >
      <BaseRuleControl
        ruleGroups={[ruleGroup]}
        shapeKey="shape-1"
        shapeRuleGroupIds={["rg-1"]}
        {...props}
      />
    </RecoilRoot>,
    { mockClient: createMockCogniteClient({ project: "p" }) }
  );
}

describe("BaseRuleControl", () => {
  it("shows empty state when no rule groups exist", () => {
    renderControl({ ruleGroups: [], shapeRuleGroupIds: [] });
    expect(
      screen.getByText("Create a rule group first, then add it to shapes")
    ).toBeInTheDocument();
  });

  it("lists the shape's groups in the Rules tab order, not the assignment order", () => {
    const groups = [
      makeRuleGroup({ id: "rg-b", name: "Second in tab" }),
      makeRuleGroup({ id: "rg-a", name: "First in tab" }),
    ];
    renderControl({
      ruleGroups: [groups[1]!, groups[0]!],
      shapeRuleGroupIds: ["rg-b", "rg-a", "rg-b"],
    });
    const names = screen.getAllByText(/in tab$/).map((el) => el.textContent);
    expect(names).toEqual(["First in tab", "Second in tab"]);
  });

  it("shows unassigned message when groups exist but none on shape", () => {
    renderControl({ shapeRuleGroupIds: [] });
    expect(screen.getByText("No rule groups assigned to this tag")).toBeInTheDocument();
  });

  it("renders awaiting evaluation when no outputs exist", () => {
    renderControl();
    expect(screen.getByText("Awaiting evaluation...")).toBeInTheDocument();
    expect(screen.getByText("Pressure rules")).toBeInTheDocument();
  });

  it("says a group that is off is turned off, not awaiting evaluation", () => {
    renderControl({
      ruleGroups: [makeRuleGroup({ id: "rg-1", name: "Pressure rules", enabled: false })],
    });
    expect(screen.getByText("Turned off. Switch it on in the Rules tab")).toBeInTheDocument();
    expect(screen.queryByText("Awaiting evaluation...")).not.toBeInTheDocument();
  });

  it("says a group is turned off when every bundle holding it is off", () => {
    renderControl({
      ruleGroups: [makeRuleGroup({ id: "rg-1", name: "Pressure rules", enabled: true })],
      ruleBundles: [
        { id: "b1", name: "B1", ruleGroupIds: ["rg-1"], enabled: false },
        { id: "b2", name: "B2", ruleGroupIds: ["rg-1"], enabled: false },
      ],
    });
    expect(screen.getByText("Turned off. Switch it on in the Rules tab")).toBeInTheDocument();
  });

  it("keeps awaiting evaluation while a group that is on has no result yet", () => {
    renderControl({
      ruleGroups: [makeRuleGroup({ id: "rg-1", name: "Pressure rules", enabled: true })],
      ruleBundles: [
        { id: "b1", name: "B1", ruleGroupIds: ["rg-1"], enabled: false },
        { id: "b2", name: "B2", ruleGroupIds: ["rg-1"], enabled: true },
      ],
    });
    expect(screen.getByText("Awaiting evaluation...")).toBeInTheDocument();
  });

  it("prefers evalOutputs over latestRuleEvaluation atom", () => {
    renderControl(
      {
        evalOutputs: [
          makeRuleOutput({
            id: "rg-1",
            expression: "pressure > 100",
            fill: "#22c55e",
          }),
        ],
      },
      [
        {
          shapeKey: "shape-1",
          output: [makeRuleOutput({ id: "rg-1", expression: "ignored", fill: "#ef4444" })],
          errors: [],
        },
      ]
    );
    expect(screen.getByText(/pressure > 100/i)).toBeInTheDocument();
  });

  it("shows rule error text and warning icon branch", () => {
    renderControl({}, [
      {
        shapeKey: "shape-1",
        output: [makeRuleOutput({ id: "rg-1", error: "Division by zero" })],
        errors: [],
      },
    ]);
    expect(screen.getByText("Division by zero")).toBeInTheDocument();
  });

  describe("reading the open blueprint", () => {
    const group = makeRuleGroup({ id: "rg-1", name: "Pressure rules", enabled: true });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group], ruleBundles: [] });
    let setBlueprint: ReturnType<typeof useSetRecoilState<typeof blueprint | undefined>>;
    function BlueprintSetter() {
      setBlueprint = useSetRecoilState(activeBlueprintAtom);
      return null;
    }
    const renderWithBlueprint = (onRender: () => void) =>
      renderWithProviders(
        <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
          <BlueprintSetter />
          <Profiler id="rule-control" onRender={onRender}>
            <BaseRuleControl ruleGroups={[group]} shapeKey="shape-1" shapeRuleGroupIds={["rg-1"]} />
          </Profiler>
        </RecoilRoot>,
        { mockClient: createMockCogniteClient({ project: "p" }) }
      );

    it("follows a switch of the open blueprint at once", () => {
      renderWithBlueprint(() => {});
      expect(screen.getByText("Awaiting evaluation...")).toBeInTheDocument();

      act(() => setBlueprint({ ...blueprint, ruleGroups: [{ ...group, enabled: false }] }));

      expect(screen.getByText("Turned off. Switch it on in the Rules tab")).toBeInTheDocument();
    });

    it("does not render again when something else in the blueprint changes", () => {
      let renders = 0;
      renderWithBlueprint(() => {
        renders += 1;
      });
      const rendersAtOpen = renders;

      act(() => setBlueprint({ ...blueprint, name: "Renamed", ornateShapes: [] }));

      expect(renders).toBe(rendersAtOpen);
    });
  });

  describe("changing a group's scope from the selected shape", () => {
    const TS_VIEW = { space: "cdf_cdm", view: "CogniteTimeSeries", version: "v1" };
    const tsGroup = (id: string, tags?: string[], extra: Partial<RuleGroup> = {}): RuleGroup =>
      makeRuleGroup({
        id,
        name: `Group ${id}`,
        tags,
        rules: [
          {
            id: `${id}-r`,
            type: "single",
            expression: "x > 1",
            output: { fill: "red" },
            propertyBinding: [
              { ...TS_VIEW, property: "x", extractor: "CURRENT_VALUE" } as PropertyBinding,
            ],
          },
        ],
        ...extra,
      });
    const node = (attrs: Record<string, unknown>) =>
      ({ attrs, id: () => String(attrs.id ?? "") }) as unknown as Konva.Node;
    const chip = node({ id: "chip-1", coreTimeseriesExternalId: "ts-1" });
    const freeRect = node({ id: "free-rect", type: "RECT" });

    let editor: ReturnType<typeof vi.fn<(edit: RuleScopeEdit) => boolean>>;
    let unregister: () => void;
    beforeEach(() => {
      mockIsSuperUser.mockReturnValue(false);
      editor = vi.fn((_edit: RuleScopeEdit) => true);
      unregister = registerRuleScopeEditor(editor);
    });
    afterEach(() => unregister());

    const renderScoped = (
      groups: RuleGroup[],
      onShape: string[],
      selected: Konva.Node,
      canEdit = true
    ) =>
      renderWithProviders(
        <RecoilRoot initializeState={({ set }) => set(selectedShapesAtom, [selected])}>
          <BaseRuleControl
            ruleGroups={groups}
            shapeKey={String(selected.attrs.id)}
            shapeRuleGroupIds={onShape}
            canEdit={canEdit}
          />
        </RecoilRoot>,
        { mockClient: createMockCogniteClient({ project: "p" }) }
      );

    it("adds a linked shape's resource to the group's tags", async () => {
      const user = userEvent.setup();
      renderScoped([tsGroup("g1", ["ts-1"]), tsGroup("g2", ["ts-2"])], ["g1"], chip);
      await user.click(screen.getByRole("button", { name: "Apply a rule group…" }));
      await user.click(screen.getByRole("button", { name: "Group g2" }));
      expect(editor).toHaveBeenCalledWith({ groupId: "g2", tags: ["ts-1", "ts-2"] });
    });

    it("removes a linked shape's resource from the group's tags", async () => {
      const user = userEvent.setup();
      renderScoped([tsGroup("g1", ["ts-1", "ts-2"])], ["g1"], chip);
      await user.click(screen.getByRole("button", { name: "Remove from Group g1" }));
      expect(editor).toHaveBeenCalledWith({ groupId: "g1", tags: ["ts-2"] });
    });

    it("says a group scoped to all applies to all instead of offering removal", () => {
      renderScoped([tsGroup("g1")], ["g1"], chip);
      expect(screen.getByText("Applies to all time series")).toBeInTheDocument();
      expect(screen.queryByRole("button", { name: "Remove from Group g1" })).toBeNull();
    });

    it("won't remove the last resource of a specific scope", () => {
      renderScoped([tsGroup("g1", ["ts-1"])], ["g1"], chip);
      expect(screen.getByRole("button", { name: "Remove from Group g1" })).toBeDisabled();
      expect(LAST_RESOURCE_REASON).toMatch(/Only resource/);
    });

    it("assigns and unassigns an unlinked shape explicitly", async () => {
      const user = userEvent.setup();
      const { unmount } = renderScoped([tsGroup("g1"), tsGroup("g2")], ["g1"], freeRect);
      await user.click(screen.getByRole("button", { name: "Apply a rule group…" }));
      await user.click(screen.getByRole("button", { name: "Group g2" }));
      expect(editor).toHaveBeenLastCalledWith({ groupId: "g2", addExplicit: ["free-rect"] });

      await user.click(screen.getByRole("button", { name: "Remove from Group g1" }));
      expect(editor).toHaveBeenLastCalledWith({ groupId: "g1", removeExplicit: ["free-rect"] });
      unmount();
    });

    it("keeps library groups read-only", async () => {
      const user = userEvent.setup();
      const lib = tsGroup("lib", ["ts-1", "ts-2"], { isGlobal: true });
      const libOther = tsGroup("lib2", ["ts-3"], { isGlobal: true });
      renderScoped([lib, libOther], ["lib"], chip);
      expect(screen.getByRole("button", { name: "Remove from Group lib" })).toBeDisabled();
      await user.click(screen.getByRole("button", { name: "Apply a rule group…" }));
      expect(screen.getByRole("button", { name: "Group lib2" })).toBeDisabled();
      expect(editor).not.toHaveBeenCalled();
      expect(LIBRARY_SCOPE_REASON).toMatch(/Rule Library/);
    });

    it("keeps a library group read-only for a superuser too (the Rule Library changes it)", () => {
      mockIsSuperUser.mockReturnValue(true);
      renderScoped([tsGroup("lib", ["ts-1", "ts-2"], { isGlobal: true })], ["lib"], chip);
      expect(screen.getByRole("button", { name: "Remove from Group lib" })).toBeDisabled();
      expect(editor).not.toHaveBeenCalled();
    });

    it("says when no other group can apply", async () => {
      const user = userEvent.setup();
      renderScoped([tsGroup("g1")], ["g1"], chip);
      await user.click(screen.getByRole("button", { name: "Apply a rule group…" }));
      expect(screen.getByText(NO_APPLICABLE_GROUP_TEXT)).toBeInTheDocument();
    });

    it("offers no scope changes without edit access", () => {
      renderScoped([tsGroup("g1", ["ts-1", "ts-2"])], ["g1"], chip, false);
      expect(screen.queryByRole("button", { name: "Apply a rule group…" })).toBeNull();
      expect(screen.queryByRole("button", { name: "Remove from Group g1" })).toBeNull();
    });

    it("waits for the Rules drawer before changing anything", () => {
      unregister();
      renderScoped([tsGroup("g1", ["ts-1", "ts-2"])], ["g1"], chip);
      expect(screen.getByRole("button", { name: "Remove from Group g1" })).toBeDisabled();
      expect(screen.getByRole("button", { name: "Apply a rule group…" })).toBeDisabled();
    });
  });
});
