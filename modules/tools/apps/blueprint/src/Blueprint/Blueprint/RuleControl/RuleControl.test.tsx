import { BaseRuleControl } from "@/Blueprint/Blueprint/RuleControl/RuleControl";
import {
  type RuleScopeEdit,
  registerRuleScopeEditor,
} from "@/Blueprint/RuleGroupDrawer/rule-scope-bridge";
import type { PropertyBinding, RuleGroup } from "@/Blueprint/typings";
import { selectedShapesAtom } from "@/ornate/state";
import { makeRuleGroup, makeRuleOutput } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import type Konva from "konva";
import { RecoilRoot } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("@/Blueprint/hooks/useIsSuperUser", () => ({ useIsSuperUser: () => false }));
vi.mock("@/Blueprint/hooks/useQuery/useRuleViewKinds", () => ({
  useRuleViewKinds: () => new Map([["cdf_cdm:CogniteTimeSeries/v1", "timeseries" as const]]),
}));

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
          {
            space: "cdf_cdm",
            view: "CogniteTimeSeries",
            version: "v1",
            property: "x",
            extractor: "CURRENT_VALUE",
          } as PropertyBinding,
        ],
      },
    ],
    ...extra,
  });

describe("BaseRuleControl", () => {
  let editor: ReturnType<typeof vi.fn<(edit: RuleScopeEdit) => boolean>>;
  let unregister: () => void;
  beforeEach(() => {
    editor = vi.fn((_edit: RuleScopeEdit) => true);
    unregister = registerRuleScopeEditor(editor);
  });
  afterEach(() => unregister());

  it("shows empty, turned-off, and evaluated states", () => {
    const { rerender } = renderWithProviders(
      <RecoilRoot>
        <BaseRuleControl ruleGroups={[]} shapeKey="s1" shapeRuleGroupIds={[]} />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );
    expect(
      screen.getByText("Create a rule group first, then add it to shapes")
    ).toBeInTheDocument();

    rerender(
      <RecoilRoot>
        <BaseRuleControl
          ruleGroups={[makeRuleGroup({ id: "rg-1", name: "Pressure", enabled: false })]}
          shapeKey="s1"
          shapeRuleGroupIds={["rg-1"]}
        />
      </RecoilRoot>
    );
    expect(screen.getByText("Turned off. Switch it on in the Rules tab")).toBeInTheDocument();

    rerender(
      <RecoilRoot>
        <BaseRuleControl
          ruleGroups={[makeRuleGroup({ id: "rg-1", name: "Pressure", enabled: true })]}
          shapeKey="s1"
          shapeRuleGroupIds={["rg-1"]}
          evalOutputs={[
            makeRuleOutput({ id: "rg-1", expression: "pressure > 100", fill: "#22c55e" }),
          ]}
        />
      </RecoilRoot>
    );
    expect(screen.getByText(/pressure > 100/i)).toBeInTheDocument();
  });

  it("adds and removes a linked shape resource from group tags", async () => {
    const user = userEvent.setup();
    const chip = {
      attrs: { id: "chip-1", coreTimeseriesExternalId: "ts-1" },
      id: () => "chip-1",
    } as unknown as Konva.Node;
    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(selectedShapesAtom, [chip])}>
        <BaseRuleControl
          ruleGroups={[tsGroup("g1", ["ts-1", "ts-2"]), tsGroup("g2", ["ts-3"])]}
          shapeKey="chip-1"
          shapeRuleGroupIds={["g1"]}
          canEdit
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );
    await user.click(screen.getByRole("button", { name: "Apply a rule group…" }));
    await user.click(screen.getByRole("button", { name: "Group g2" }));
    expect(editor).toHaveBeenCalledWith({ groupId: "g2", tags: ["ts-1", "ts-3"] });

    await user.click(screen.getByRole("button", { name: "Remove from Group g1" }));
    expect(editor).toHaveBeenCalledWith({ groupId: "g1", tags: ["ts-2"] });
  });
});
