import type { RuleGroupScopeChange } from "@/Blueprint/components/RuleGroupScopeEditor/scope-draft";
import { activeBlueprintAtom } from "@/Blueprint/state";
import type { RuleGroup } from "@/Blueprint/typings";
import { makeBlueprintDefinition, makeRuleGroup } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { RecoilRoot } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { RuleGroupModal, type RuleGroupModalApplyMeta } from "./RuleGroupModal";

vi.mock("@/Blueprint/hooks/useIsSuperUser", () => ({ useIsSuperUser: vi.fn(() => false) }));
vi.mock("@/services/atlas-agent/cdfHelper", () => ({ runAgentTurn: vi.fn() }));
vi.mock("@/Blueprint/agent/blueprintToolHandlers", () => ({
  dispatchBlueprintClientTool: vi.fn(),
}));
vi.mock("@/Blueprint/RuleGroupDrawer/RuleGroupDrawer", () => ({
  EditableInput: ({
    value,
    onValueChange,
  }: { value: string; onValueChange: (v: string) => void }) => (
    <input
      aria-label="Rule group name"
      value={value}
      onChange={(e) => onValueChange(e.target.value)}
    />
  ),
  RuleGroupDrawer: () => <div data-testid="rule-group-drawer-stub" />,
}));

type OnApplyFn = (
  group: RuleGroup,
  scopeChange: RuleGroupScopeChange | undefined,
  meta: RuleGroupModalApplyMeta
) => void;

describe("RuleGroupModal", () => {
  beforeEach(() => vi.clearAllMocks());

  it("renders draft group name and calls onApply when Create rule group is clicked", async () => {
    const user = userEvent.setup();
    const onApply = vi.fn<OnApplyFn>();
    const onClose = vi.fn();
    const draftGroup = makeRuleGroup({ id: "rg-draft", name: "Draft group" });

    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => set(activeBlueprintAtom, makeBlueprintDefinition())}
      >
        <RuleGroupModal
          visible
          isNew
          draftGroup={draftGroup}
          onApply={onApply}
          onClose={onClose}
          hasEditAccess
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByDisplayValue("Draft group")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Create rule group" }));
    expect(onApply).toHaveBeenCalledTimes(1);
  });

  it("disables Create rule group when name is empty", async () => {
    const user = userEvent.setup();
    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => set(activeBlueprintAtom, makeBlueprintDefinition())}
      >
        <RuleGroupModal
          visible
          isNew
          draftGroup={makeRuleGroup({ id: "rg-draft", name: "Draft group" })}
          onApply={vi.fn()}
          onClose={vi.fn()}
          hasEditAccess
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient() }
    );

    await user.clear(screen.getByLabelText("Rule group name"));
    expect(screen.getByRole("button", { name: "Create rule group" })).toBeDisabled();
  });
});
