import type { RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { RuleBundleDrawer } from "./RuleBundleDrawer";

// Consumed via direct hook import; stubbed to pin superuser status for permission checks.
vi.mock("@/Blueprint/hooks/useIsSuperUser", () => ({
  useIsSuperUser: () => false,
}));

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

  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("renders member rule group names", () => {
    renderWithProviders(
      <RuleBundleDrawer
        bundle={bundle}
        allRuleGroups={[groupA, groupB]}
        hasEditAccess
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

    expect(screen.getByText("Group A")).toBeInTheDocument();
    expect(screen.getByText("Rule groups in bundle")).toBeInTheDocument();
  });

  it("calls onRemoveGroupFromBundle when remove is clicked", async () => {
    const user = userEvent.setup();
    const onRemove = vi.fn();

    renderWithProviders(
      <RuleBundleDrawer
        bundle={bundle}
        allRuleGroups={[groupA, groupB]}
        hasEditAccess
        onUpdate={vi.fn()}
        onBack={vi.fn()}
        onRemoveGroupFromBundle={onRemove}
        onAssignGroupToBundle={vi.fn()}
        onCreateNewRuleGroupInBundle={vi.fn()}
        onEditRuleGroupInBundle={vi.fn()}
        onFinish={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await user.click(screen.getByRole("button", { name: "Remove from bundle" }));
    expect(onRemove).toHaveBeenCalledWith("g-a");
  });

  it("calls onAssignGroupToBundle when selecting from dropdown", async () => {
    const user = userEvent.setup();
    const onAssign = vi.fn();

    renderWithProviders(
      <RuleBundleDrawer
        bundle={bundle}
        allRuleGroups={[groupA, groupB]}
        hasEditAccess
        onUpdate={vi.fn()}
        onBack={vi.fn()}
        onRemoveGroupFromBundle={vi.fn()}
        onAssignGroupToBundle={onAssign}
        onCreateNewRuleGroupInBundle={vi.fn()}
        onEditRuleGroupInBundle={vi.fn()}
        onFinish={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    const select = screen.getByText("Choose a group…");
    await user.click(select);
    await user.click(await screen.findByText("Group B"));
    expect(onAssign).toHaveBeenCalledWith("g-b");
  });

  it("calls onFinish when Finish is clicked", async () => {
    const user = userEvent.setup();
    const onFinish = vi.fn();

    renderWithProviders(
      <RuleBundleDrawer
        bundle={bundle}
        allRuleGroups={[groupA, groupB]}
        hasEditAccess
        onUpdate={vi.fn()}
        onBack={vi.fn()}
        onRemoveGroupFromBundle={vi.fn()}
        onAssignGroupToBundle={vi.fn()}
        onCreateNewRuleGroupInBundle={vi.fn()}
        onEditRuleGroupInBundle={vi.fn()}
        onFinish={onFinish}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await user.click(screen.getByRole("button", { name: "Finish" }));
    expect(onFinish).toHaveBeenCalled();
  });

  it("calls onEditRuleGroupInBundle when Edit is clicked on a member", async () => {
    const user = userEvent.setup();
    const onEdit = vi.fn();

    renderWithProviders(
      <RuleBundleDrawer
        bundle={bundle}
        allRuleGroups={[groupA, groupB]}
        hasEditAccess
        onUpdate={vi.fn()}
        onBack={vi.fn()}
        onRemoveGroupFromBundle={vi.fn()}
        onAssignGroupToBundle={vi.fn()}
        onCreateNewRuleGroupInBundle={vi.fn()}
        onEditRuleGroupInBundle={onEdit}
        onFinish={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await user.click(screen.getByRole("button", { name: "Edit rule group Group A" }));
    expect(onEdit).toHaveBeenCalledWith(groupA);
  });

  it("expands member row to show scope and rules when caret is clicked", async () => {
    const user = userEvent.setup();

    renderWithProviders(
      <RuleBundleDrawer
        bundle={bundle}
        allRuleGroups={[groupA, groupB]}
        hasEditAccess
        onUpdate={vi.fn()}
        onBack={vi.fn()}
        onRemoveGroupFromBundle={vi.fn()}
        onAssignGroupToBundle={vi.fn()}
        onCreateNewRuleGroupInBundle={vi.fn()}
        onFinish={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.queryByText("true")).not.toBeInTheDocument();
    await user.click(screen.getByTitle("Expand conditions"));
    expect(await screen.findByText(/Applies to asset shapes on a blueprint/i)).toBeInTheDocument();
    expect(await screen.findByText("true")).toBeInTheDocument();
  });

  it("shows linked time series tags in expanded scope when present", async () => {
    const user = userEvent.setup();
    const taggedGroup: RuleGroup = {
      ...groupA,
      tags: ["PI-12345", "PI-67890"],
    };

    renderWithProviders(
      <RuleBundleDrawer
        bundle={bundle}
        allRuleGroups={[taggedGroup, groupB]}
        hasEditAccess
        onUpdate={vi.fn()}
        onBack={vi.fn()}
        onRemoveGroupFromBundle={vi.fn()}
        onAssignGroupToBundle={vi.fn()}
        onCreateNewRuleGroupInBundle={vi.fn()}
        onFinish={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await user.click(screen.getByTitle("Expand conditions"));
    expect(await screen.findByText("PI-12345")).toBeInTheDocument();
    expect(screen.getByText("PI-67890")).toBeInTheDocument();
    expect(screen.getByText(/Does not apply to asset shapes/i)).toBeInTheDocument();
  });

  it("shows empty bundle message when no member groups are assigned", () => {
    renderWithProviders(
      <RuleBundleDrawer
        bundle={{ ...bundle, ruleGroupIds: [] }}
        allRuleGroups={[groupA, groupB]}
        hasEditAccess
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

    expect(screen.getByText(/No groups yet/i)).toBeInTheDocument();
  });

  it("only lists groups not already in the bundle in assign dropdown", async () => {
    const user = userEvent.setup();
    const onAssign = vi.fn();
    renderWithProviders(
      <RuleBundleDrawer
        bundle={{ ...bundle, ruleGroupIds: ["g-a"] }}
        allRuleGroups={[groupA, groupB]}
        hasEditAccess
        onUpdate={vi.fn()}
        onBack={vi.fn()}
        onRemoveGroupFromBundle={vi.fn()}
        onAssignGroupToBundle={onAssign}
        onCreateNewRuleGroupInBundle={vi.fn()}
        onEditRuleGroupInBundle={vi.fn()}
        onFinish={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("Group A")).toBeInTheDocument();
    await user.click(screen.getByText("Choose a group…"));
    await user.click(await screen.findByText("Group B"));
    expect(onAssign).toHaveBeenCalledWith("g-b");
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
