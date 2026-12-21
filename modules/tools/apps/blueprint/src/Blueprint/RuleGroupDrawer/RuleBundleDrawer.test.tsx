import type { RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { RuleBundleDrawer } from "./RuleBundleDrawer";

vi.mock("@/Blueprint/hooks/useIsSuperUser", () => ({ useIsSuperUser: () => false }));

describe("RuleBundleDrawer", () => {
  const groupA: RuleGroup = {
    id: "g-a",
    name: "Group A",
    rules: [{ id: "r1", type: "single", expression: "true", output: { fill: "#00ff00" } }],
  };
  const groupB: RuleGroup = {
    id: "g-b",
    name: "Group B",
    rules: [{ id: "r2", type: "single", expression: "false", output: { fill: "#ff0000" } }],
  };
  const bundle: RuleBundle = {
    id: "b1",
    name: "Bundle One",
    description: "d0",
    ruleGroupIds: ["g-a"],
  };

  beforeEach(() => vi.clearAllMocks());

  it("renders members, assigns a group, removes a group, and calls onFinish", async () => {
    const user = userEvent.setup();
    const onRemove = vi.fn();
    const onAssign = vi.fn();
    const onFinish = vi.fn();

    renderWithProviders(
      <RuleBundleDrawer
        bundle={bundle}
        allRuleGroups={[groupA, groupB]}
        hasEditAccess
        onUpdate={vi.fn()}
        onBack={vi.fn()}
        onRemoveGroupFromBundle={onRemove}
        onAssignGroupToBundle={onAssign}
        onCreateNewRuleGroupInBundle={vi.fn()}
        onEditRuleGroupInBundle={vi.fn()}
        onFinish={onFinish}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("Group A")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Remove from bundle" }));
    expect(onRemove).toHaveBeenCalledWith("g-a");

    await user.click(screen.getByText("Choose a group…"));
    await user.click(await screen.findByText("Group B"));
    expect(onAssign).toHaveBeenCalledWith("g-b");

    await user.click(screen.getByRole("button", { name: "Finish" }));
    expect(onFinish).toHaveBeenCalled();
  });

  it("hides assign/remove controls when user lacks edit access", () => {
    renderWithProviders(
      <RuleBundleDrawer
        bundle={bundle}
        allRuleGroups={[groupA]}
        hasEditAccess={false}
        onUpdate={vi.fn()}
        onBack={vi.fn()}
        onRemoveGroupFromBundle={vi.fn()}
        onAssignGroupToBundle={vi.fn()}
        onCreateNewRuleGroupInBundle={vi.fn()}
        onEditRuleGroupInBundle={vi.fn()}
        onFinish={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.queryByRole("button", { name: "Remove from bundle" })).not.toBeInTheDocument();
    expect(screen.queryByText("Choose a group…")).not.toBeInTheDocument();
  });
});
