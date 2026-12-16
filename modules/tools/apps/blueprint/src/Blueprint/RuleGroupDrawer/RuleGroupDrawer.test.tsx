import { activeBlueprintAtom, explicitSaveInProgressAtom } from "@/Blueprint/state";
import type { RuleGroup } from "@/Blueprint/typings";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { fireEvent, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { RecoilRoot } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  EditableInput,
  GradientRuleForm,
  RuleDisplay,
  RuleForm,
  RuleGroupDrawer,
  sortRulesByPriority,
} from "./RuleGroupDrawer";

const useRelationPropertiesQueryMock = vi.hoisted(() =>
  vi.fn((_space?: string, _externalId?: string, _version?: string) => ({
    data: [] as Array<{
      identifier: string;
      dmDisplayName?: string;
      category: string;
      reverseInfo?: {
        space: string;
        externalId: string;
        version: string;
        property: string;
      };
    }>,
    isLoading: false,
    error: null as Error | null,
  }))
);

// Consumed via a direct hook import; stubbed to provide relation property schema without network queries.
vi.mock("@/Blueprint/hooks/useQuery/useRelationPropertiesQuery", () => ({
  useRelationPropertiesQuery: (space: string, externalId: string, version: string) =>
    useRelationPropertiesQueryMock(space, externalId, version),
}));

const { mockNavigation } = vi.hoisted(() => ({
  mockNavigation: { current: undefined as { navigate: (page: string) => void } | undefined },
}));

// The real context needs the app's provider; the drawer only asks it to switch pages.
vi.mock("@/contexts/NavigationContext", () => ({
  useOptionalNavigation: () => mockNavigation.current,
}));

const { mockIsSuperUser } = vi.hoisted(() => ({ mockIsSuperUser: vi.fn(() => false) }));

// Consumed via a direct hook import; stubbed so the test controls superuser permission states directly.
vi.mock("@/Blueprint/hooks/useIsSuperUser", () => ({
  useIsSuperUser: () => mockIsSuperUser(),
}));

// Collaborator component has complex search UI; a light stub allows triggering resource selection directly.
vi.mock("@/Blueprint/ResourceAutoComplete", () => ({
  ResourceAutoComplete: ({
    setSelectedResource,
  }: {
    setSelectedResource: (resource: { externalId?: string }) => void;
  }) => (
    <button
      type="button"
      data-testid="resource-autocomplete-stub"
      onClick={() => setSelectedResource({ externalId: "ts-new" })}
    >
      Add tag
    </button>
  ),
}));

// Collaborator component imports canvas styling controls; stubbed to trigger style changes directly.
vi.mock("@/ornate/react/components", () => ({
  StyleSelector: ({
    onChange,
  }: {
    onChange?: (next: { fill?: string; stroke?: string }) => void;
  }) => (
    <button
      type="button"
      data-testid="style-selector-stub"
      onClick={() => onChange?.({ fill: "#ff0000", stroke: "#00ff00" })}
    >
      Style
    </button>
  ),
}));

// Third-party color picker requires DOM/canvas; stub renders a simple button for gradient selection.
vi.mock("react-best-gradient-color-picker", () => ({
  default: ({
    onChange,
  }: {
    onChange?: (color: string) => void;
  }) => (
    <button
      type="button"
      data-testid="gradient-color-picker-stub"
      onClick={() => onChange?.("linear-gradient(90deg, #111 0%, #eee 100%)")}
    >
      Pick gradient
    </button>
  ),
}));

function mockWorkOrderRelationProperties() {
  useRelationPropertiesQueryMock.mockImplementation((_space, externalId) => {
    if (externalId === "WorkOrder") {
      return {
        data: [{ identifier: "status", dmDisplayName: "Status", category: "scalar" }],
        isLoading: false,
        error: null,
      };
    }
    return {
      data: [
        {
          identifier: "workOrders",
          dmDisplayName: "Work Orders",
          category: "reverse_direct",
          reverseInfo: {
            space: "sp_enterprise",
            externalId: "WorkOrder",
            version: "v1",
            property: "asset",
          },
        },
      ],
      isLoading: false,
      error: null,
    };
  });
}

beforeEach(() => {
  useRelationPropertiesQueryMock.mockReturnValue({
    data: [],
    isLoading: false,
    error: null,
  });
});

function renderDrawer(
  ruleGroup: RuleGroup,
  options?: { onUpdate?: (g: RuleGroup) => void; onFinish?: () => void }
) {
  const onUpdate = options?.onUpdate ?? vi.fn();
  const onFinish = options?.onFinish ?? vi.fn();
  const blueprint = makeBlueprintDefinition({
    ruleGroups: [ruleGroup],
  });

  return {
    onUpdate,
    onFinish,
    ...renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer ruleGroup={ruleGroup} onUpdate={onUpdate} onFinish={onFinish} />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    ),
  };
}

describe("sortRulesByPriority", () => {
  it("orders rules by priority ascending with stable tie-break", () => {
    const rules = [
      makeRule({ id: "b", priority: 2 }),
      makeRule({ id: "a", priority: 0 }),
      makeRule({ id: "c" }),
    ];
    expect(sortRulesByPriority(rules).map((r) => r.id)).toEqual(["a", "b", "c"]);
  });
});

describe("RuleGroupDrawer", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mockIsSuperUser.mockReturnValue(false);
    useRelationPropertiesQueryMock.mockReturnValue({
      data: [],
      isLoading: false,
      error: null,
    });
  });

  it("renders rule group name and finish action", () => {
    const group = makeRuleGroup({ name: "Pressure alerts", rules: [makeRule({ name: "High P" })] });
    renderDrawer(group);

    expect(screen.getByDisplayValue("Pressure alerts")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Finish" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Add rule" })).toBeInTheDocument();
  });

  it("calls onFinish when Finish is clicked", async () => {
    const group = makeRuleGroup({ rules: [] });
    const onFinish = vi.fn();
    renderDrawer(group, { onFinish });

    await userEvent.click(screen.getByRole("button", { name: "Finish" }));
    expect(onFinish).toHaveBeenCalledTimes(1);
  });

  it("calls onFinish when back button is clicked", async () => {
    const group = makeRuleGroup({ rules: [] });
    const onFinish = vi.fn();
    renderDrawer(group, { onFinish });

    await userEvent.click(screen.getByRole("button", { name: "Back to rules" }));
    expect(onFinish).toHaveBeenCalledTimes(1);
  });

  it("updates rule group name on change", async () => {
    const group = makeRuleGroup({ name: "Old name", rules: [] });
    const onUpdate = vi.fn();
    renderDrawer(group, { onUpdate });

    const nameInput = screen.getByDisplayValue("Old name");
    fireEvent.change(nameInput, { target: { value: "New name" } });
    fireEvent.blur(nameInput);
    expect(onUpdate).toHaveBeenCalledWith(expect.objectContaining({ name: "New name" }));
  });

  it("opens add rule form in embedded mode", async () => {
    const group = makeRuleGroup({ rules: [] });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer ruleGroup={group} onUpdate={vi.fn()} onFinish={vi.fn()} embedded />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    await userEvent.click(screen.getByRole("button", { name: "Add expression" }));
    expect(screen.getByRole("button", { name: "Create rule" })).toBeInTheDocument();
  });

  it("calls onSaveGlobal in library mode", async () => {
    const group = makeRuleGroup({ name: "Library Group", rules: [] });
    const onSaveGlobal = vi.fn().mockResolvedValue(undefined);
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer
          ruleGroup={group}
          onUpdate={vi.fn()}
          onFinish={vi.fn()}
          onSaveGlobal={onSaveGlobal}
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    await userEvent.click(screen.getByRole("button", { name: "Save to Library" }));
    expect(onSaveGlobal).toHaveBeenCalledWith(expect.objectContaining({ isGlobal: true }));
  });

  it("disables add rule when group is read-only global", () => {
    const group = makeRuleGroup({ isGlobal: true, rules: [] });
    renderDrawer(group, { onUpdate: vi.fn() });

    expect(screen.getByRole("button", { name: "Add rule" })).toBeDisabled();
  });

  it("shows embedded empty-state hints when rules list is empty", () => {
    const group = makeRuleGroup({ rules: [] });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer ruleGroup={group} onUpdate={vi.fn()} onFinish={vi.fn()} embedded />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    expect(
      screen.getByText(/apply fill colors when property or relation conditions match/i)
    ).toBeInTheDocument();
    expect(
      screen.getByText(/map a numeric property to a continuous color scale/i)
    ).toBeInTheDocument();
  });

  it("opens gradient rule form from embedded add button", async () => {
    const group = makeRuleGroup({ rules: [] });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer ruleGroup={group} onUpdate={vi.fn()} onFinish={vi.fn()} embedded />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    await userEvent.click(screen.getByRole("button", { name: "Add gradient" }));
    expect(screen.getByLabelText("Attribute")).toBeInTheDocument();
  });

  it("removes a rule when delete is clicked", async () => {
    const rule = makeRule({ id: "r-del", name: "Delete me" });
    const group = makeRuleGroup({ rules: [rule] });
    const onUpdate = vi.fn();
    renderDrawer(group, { onUpdate });

    await userEvent.click(screen.getByRole("button", { name: "Delete rule" }));
    expect(onUpdate).toHaveBeenLastCalledWith(expect.objectContaining({ rules: [] }));
  });

  it("keeps Apply disabled until expression value is provided", async () => {
    const group = makeRuleGroup({ rules: [] });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer ruleGroup={group} onUpdate={vi.fn()} onFinish={vi.fn()} embedded />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    await userEvent.click(screen.getByRole("button", { name: "Add expression" }));
    const applyBtn = screen.getByRole("button", { name: "Create rule" });
    expect(applyBtn).toBeDisabled();

    await userEvent.type(screen.getByLabelText("Property"), "pressure");
    await userEvent.type(screen.getByLabelText("Value"), "10");
    expect(applyBtn).not.toBeDisabled();
  });

  it("edits and saves a rule through userEvent flow", async () => {
    const rule = makeRule({
      id: "r-edit-flow",
      name: "Flow rule",
      expression: "pressure > 10",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "CURRENT_VALUE",
        },
      ],
    });
    const group = makeRuleGroup({ rules: [rule] });
    const onUpdate = vi.fn();
    renderDrawer(group, { onUpdate });
    onUpdate.mockClear();

    await userEvent.click(screen.getByRole("button", { name: "Edit rule" }));
    const nameInput = screen.getByDisplayValue("Flow rule");
    await userEvent.clear(nameInput);
    await userEvent.type(nameInput, "Updated rule");
    await userEvent.click(screen.getByRole("button", { name: "Apply" }));

    expect(onUpdate).toHaveBeenCalledWith(
      expect.objectContaining({
        rules: [expect.objectContaining({ name: "Updated rule" })],
      })
    );
  });

  it("shows loading while onSaveGlobal is in progress", async () => {
    let resolveSave!: () => void;
    const onSaveGlobal = vi.fn(
      () =>
        new Promise<void>((resolve) => {
          resolveSave = resolve;
        })
    );
    const group = makeRuleGroup({ name: "Library Group", rules: [] });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer
          ruleGroup={group}
          onUpdate={vi.fn()}
          onFinish={vi.fn()}
          onSaveGlobal={onSaveGlobal}
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    const saveBtn = screen.getByRole("button", { name: "Save to Library" });
    await userEvent.click(saveBtn);
    expect(onSaveGlobal).toHaveBeenCalled();
    resolveSave();
    await vi.waitFor(() => expect(onSaveGlobal).toHaveBeenCalledTimes(1));
  });

  it("shows global sharing switch for super users", () => {
    mockIsSuperUser.mockReturnValue(true);
    const group = makeRuleGroup({ rules: [], isGlobal: false });
    const { container } = renderDrawer(group);

    expect(container.querySelector('input[name="rule-group-is-global"]')).toBeInTheDocument();
  });

  it("disables global switch when hasEditAccess is false", () => {
    mockIsSuperUser.mockReturnValue(true);
    const group = makeRuleGroup({ rules: [], isGlobal: false });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    const { container } = renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer
          ruleGroup={group}
          onUpdate={vi.fn()}
          onFinish={vi.fn()}
          hasEditAccess={false}
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    const toggle = container.querySelector(
      'input[name="rule-group-is-global"]'
    ) as HTMLInputElement | null;
    expect(toggle).toBeDisabled();
  });

  it("opens rule editor when expandRuleId matches a rule", () => {
    const rule = makeRule({
      id: "expand-me",
      name: "Expanded rule",
      expression: "pressure > 10",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "CURRENT_VALUE",
        },
      ],
    });
    const group = makeRuleGroup({ rules: [rule] });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer
          ruleGroup={group}
          onUpdate={vi.fn()}
          onFinish={vi.fn()}
          expandRuleId="expand-me"
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    expect(screen.getByRole("button", { name: "Apply" })).toBeInTheDocument();
  });

  it("hides finish button in embedded mode", () => {
    const group = makeRuleGroup({ rules: [] });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer ruleGroup={group} onUpdate={vi.fn()} onFinish={vi.fn()} embedded />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    expect(screen.queryByRole("button", { name: "Finish" })).not.toBeInTheDocument();
  });

  it("duplicates a rule from the rule list", async () => {
    const rule = makeRule({ id: "r1", name: "Original" });
    const group = makeRuleGroup({ rules: [rule] });
    const onUpdate = vi.fn();
    renderDrawer(group, { onUpdate });

    await userEvent.click(screen.getByRole("button", { name: "Duplicate rule" }));
    expect(onUpdate).toHaveBeenCalledWith(
      expect.objectContaining({
        rules: expect.arrayContaining([
          expect.objectContaining({ id: "r1" }),
          expect.objectContaining({ name: "Original (copy)" }),
        ]),
      })
    );
  });

  it("duplicates rule without copy suffix when original has no name", async () => {
    const rule = makeRule({ id: "r-noname", name: undefined });
    const group = makeRuleGroup({ rules: [rule] });
    const onUpdate = vi.fn();
    renderDrawer(group, { onUpdate });

    await userEvent.click(screen.getByRole("button", { name: "Duplicate rule" }));
    expect(onUpdate).toHaveBeenCalledWith(
      expect.objectContaining({
        rules: expect.arrayContaining([
          expect.objectContaining({ id: "r-noname" }),
          expect.objectContaining({ name: undefined }),
        ]),
      })
    );
  });

  it("shows the library group's scope editor to super users", () => {
    mockIsSuperUser.mockReturnValue(true);
    const group = makeRuleGroup({ name: "Lib", rules: [], tags: ["ts-a"] });
    const onSaveGlobal = vi.fn().mockResolvedValue(undefined);
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer
          ruleGroup={group}
          onUpdate={vi.fn()}
          onFinish={vi.fn()}
          onSaveGlobal={onSaveGlobal}
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    expect(screen.getByTestId("rule-group-scope-editor")).toBeInTheDocument();
    expect(screen.getByRole("radio", { name: "Specific" })).toBeChecked();
    expect(screen.getByText("ts-a")).toBeInTheDocument();
  });

  it("reflects isGlobal on super user switch", () => {
    mockIsSuperUser.mockReturnValue(true);
    const group = makeRuleGroup({ rules: [], isGlobal: true });
    const { container } = renderDrawer(group);

    const toggle = container.querySelector(
      'input[name="rule-group-is-global"]'
    ) as HTMLInputElement;
    expect(toggle.checked).toBe(true);
  });

  it("shows only add actions when rules list is empty", () => {
    const group = makeRuleGroup({ rules: [] });
    renderDrawer(group);

    expect(screen.queryByRole("button", { name: "Delete rule" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Edit rule" })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Add rule" })).toBeInTheDocument();
  });

  it("renders a single rule in the list", () => {
    const rule = makeRule({ id: "r-only", name: "Only rule" });
    const group = makeRuleGroup({ rules: [rule] });
    renderDrawer(group);

    expect(screen.getByDisplayValue("Only rule")).toBeInTheDocument();
    expect(screen.getAllByRole("button", { name: "Delete rule" })).toHaveLength(1);
  });

  it("renders multiple rules sorted by priority", () => {
    const rules = [
      makeRule({ id: "r-low", name: "Low priority", priority: 2 }),
      makeRule({ id: "r-high", name: "High priority", priority: 0 }),
      makeRule({ id: "r-mid", name: "Mid priority", priority: 1 }),
    ];
    const group = makeRuleGroup({ rules });
    renderDrawer(group);

    const names = screen
      .getAllByRole("textbox")
      .map((input) => (input as HTMLInputElement).value)
      .filter((value) => value.includes("priority"));
    expect(names).toEqual(["High priority", "Mid priority", "Low priority"]);
    expect(screen.getAllByRole("button", { name: "Delete rule" })).toHaveLength(3);
  });

  it("opens expression form from embedded add button", async () => {
    const group = makeRuleGroup({ rules: [] });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer ruleGroup={group} onUpdate={vi.fn()} onFinish={vi.fn()} embedded />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    await userEvent.click(screen.getByRole("button", { name: "Add expression" }));
    expect(screen.getByRole("button", { name: "Create rule" })).toBeInTheDocument();
    expect(screen.getByDisplayValue("Rule 1")).toBeInTheDocument();
  });

  it("opens gradient form from embedded add button", async () => {
    const group = makeRuleGroup({ rules: [] });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer ruleGroup={group} onUpdate={vi.fn()} onFinish={vi.fn()} embedded />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    await userEvent.click(screen.getByRole("button", { name: "Add gradient" }));
    expect(screen.getByLabelText("Attribute")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Apply" })).toBeInTheDocument();
  });

  it("expands rule editor on edit and collapses on cancel", async () => {
    const rule = makeRule({ id: "r-edit", name: "Editable rule" });
    const group = makeRuleGroup({ rules: [rule] });
    const onUpdate = vi.fn();
    renderDrawer(group, { onUpdate });
    onUpdate.mockClear();

    await userEvent.click(screen.getByRole("button", { name: "Edit rule" }));
    expect(screen.getByRole("button", { name: "Apply" })).toBeInTheDocument();

    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.queryByRole("button", { name: "Apply" })).not.toBeInTheDocument();
    expect(onUpdate).not.toHaveBeenCalled();
  });

  it("recovers when onSaveGlobal rejects", async () => {
    const saveError = new Error("Save failed");
    let rejectionHandler: ((reason: unknown) => void) | undefined;
    const rejectionHandled = new Promise<void>((resolve) => {
      rejectionHandler = (reason: unknown) => {
        if (reason === saveError) resolve();
      };
      process.on("unhandledRejection", rejectionHandler);
    });

    const onSaveGlobal = vi.fn().mockRejectedValue(saveError);
    const group = makeRuleGroup({ name: "Library Group", rules: [] });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer
          ruleGroup={group}
          onUpdate={vi.fn()}
          onFinish={vi.fn()}
          onSaveGlobal={onSaveGlobal}
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    const saveBtn = screen.getByRole("button", { name: "Save to Library" });
    await userEvent.click(saveBtn);
    await Promise.race([
      rejectionHandled,
      vi.waitFor(() => expect(onSaveGlobal).toHaveBeenCalledTimes(1)),
    ]);
    if (rejectionHandler) process.off("unhandledRejection", rejectionHandler);
    expect(saveBtn).not.toBeDisabled();
  });

  it("toggles isGlobal via super-user switch", () => {
    mockIsSuperUser.mockReturnValue(true);
    const group = makeRuleGroup({ rules: [], isGlobal: false });
    const onUpdate = vi.fn();
    const { container } = renderDrawer(group, { onUpdate });

    const toggle = container.querySelector(
      'input[name="rule-group-is-global"]'
    ) as HTMLInputElement;
    fireEvent.click(toggle);
    expect(onUpdate).toHaveBeenCalledWith(
      expect.objectContaining({ id: group.id, name: group.name })
    );
  });

  it("removes a resource from a library group's scope", async () => {
    mockIsSuperUser.mockReturnValue(true);
    const group = makeRuleGroup({ name: "Lib", rules: [], tags: ["ts-a", "ts-b"] });
    const onUpdate = vi.fn();
    const onSaveGlobal = vi.fn().mockResolvedValue(undefined);
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer
          ruleGroup={group}
          onUpdate={onUpdate}
          onFinish={vi.fn()}
          onSaveGlobal={onSaveGlobal}
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    await userEvent.click(screen.getByRole("button", { name: "Remove ts-a" }));
    expect(onUpdate).toHaveBeenCalledWith(expect.objectContaining({ tags: ["ts-b"] }));
  });

  it("adds a searched resource to a library group's scope", async () => {
    mockIsSuperUser.mockReturnValue(true);
    const group = makeRuleGroup({ name: "Lib", rules: [], tags: ["ts-a"] });
    const onUpdate = vi.fn();
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer
          ruleGroup={group}
          onUpdate={onUpdate}
          onFinish={vi.fn()}
          onSaveGlobal={vi.fn().mockResolvedValue(undefined)}
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    // A group with no rules offers both kinds; either search adds by externalId.
    await userEvent.click(screen.getAllByTestId("resource-autocomplete-stub")[0]);
    expect(onUpdate).toHaveBeenCalledWith(expect.objectContaining({ tags: ["ts-a", "ts-new"] }));
  });

  it("hides drag handles when group is read-only global", () => {
    const rule = makeRule({ id: "r1", name: "Locked rule" });
    const group = makeRuleGroup({ isGlobal: true, rules: [rule] });
    renderDrawer(group);

    expect(screen.queryByRole("button", { name: "Reorder rule" })).not.toBeInTheDocument();
  });

  it("applies new rule via embedded Create rule confirm flow", async () => {
    const user = userEvent.setup();
    const group = makeRuleGroup({ rules: [] });
    const onUpdate = vi.fn();
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer ruleGroup={group} onUpdate={onUpdate} onFinish={vi.fn()} embedded />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    await user.click(screen.getByRole("button", { name: "Add expression" }));
    await user.type(screen.getByLabelText("Property"), "pressure");
    await user.type(screen.getByLabelText("Value"), "10");
    await user.click(screen.getByRole("button", { name: "Create rule" }));

    expect(onUpdate).toHaveBeenCalledWith(
      expect.objectContaining({
        rules: [
          expect.objectContaining({
            expression: expect.stringMatching(/pressure > 10/),
            enabled: true,
          }),
        ],
      })
    );
  });

  it("does not apply rule when validation keeps Create rule disabled", async () => {
    const user = userEvent.setup();
    const group = makeRuleGroup({ rules: [] });
    const onUpdate = vi.fn();
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer ruleGroup={group} onUpdate={onUpdate} onFinish={vi.fn()} embedded />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    await user.click(screen.getByRole("button", { name: "Add expression" }));
    const createBtn = screen.getByRole("button", { name: "Create rule" });
    expect(createBtn).toBeDisabled();
    await user.click(createBtn);
    expect(onUpdate).not.toHaveBeenCalled();
  });

  it("recovers Save to Library when onSaveGlobal throws", async () => {
    const user = userEvent.setup();
    const saveError = new Error("Validation failed");
    let rejectionHandler: ((reason: unknown) => void) | undefined;
    const rejectionHandled = new Promise<void>((resolve) => {
      rejectionHandler = (reason: unknown) => {
        if (reason === saveError) resolve();
      };
      process.on("unhandledRejection", rejectionHandler);
    });

    const onSaveGlobal = vi.fn().mockRejectedValue(saveError);
    const group = makeRuleGroup({ name: "Library Group", rules: [] });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer
          ruleGroup={group}
          onUpdate={vi.fn()}
          onFinish={vi.fn()}
          onSaveGlobal={onSaveGlobal}
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    const saveBtn = screen.getByRole("button", { name: "Save to Library" });
    await user.click(saveBtn);
    await Promise.race([
      rejectionHandled,
      vi.waitFor(() => expect(onSaveGlobal).toHaveBeenCalledTimes(1)),
    ]);
    if (rejectionHandler) process.off("unhandledRejection", rejectionHandler);
    expect(saveBtn).not.toBeDisabled();
  });

  it("deletes rule when Delete rule is confirmed with userEvent", async () => {
    const user = userEvent.setup();
    const rule = makeRule({ id: "r-confirm-del", name: "Remove on confirm" });
    const group = makeRuleGroup({ rules: [rule] });
    const onUpdate = vi.fn();
    renderDrawer(group, { onUpdate });

    await user.click(screen.getByRole("button", { name: "Delete rule" }));
    expect(onUpdate).toHaveBeenLastCalledWith(expect.objectContaining({ rules: [] }));
  });

  it("opens expression form from non-embedded Add rule dropdown", async () => {
    const user = userEvent.setup();
    const group = makeRuleGroup({ rules: [] });
    renderDrawer(group);

    await user.click(screen.getByRole("button", { name: "Add rule" }));
    await user.click(screen.getByText("Expression"));
    expect(screen.getByRole("button", { name: "Apply" })).toBeInTheDocument();
    expect(screen.getByDisplayValue("Rule 1")).toBeInTheDocument();
  });

  it("opens gradient form from non-embedded Add rule dropdown", async () => {
    const user = userEvent.setup();
    const group = makeRuleGroup({ rules: [] });
    renderDrawer(group);

    await user.click(screen.getByRole("button", { name: "Add rule" }));
    await user.click(screen.getByText("Gradient"));
    expect(screen.getByLabelText("Attribute")).toBeInTheDocument();
  });

  it("creates gradient rule via non-embedded dropdown flow", async () => {
    const user = userEvent.setup();
    const group = makeRuleGroup({ rules: [] });
    const onUpdate = vi.fn();
    renderDrawer(group, { onUpdate });

    await user.click(screen.getByRole("button", { name: "Add rule" }));
    await user.click(screen.getByText("Gradient"));
    await user.clear(screen.getByLabelText("Attribute"));
    await user.type(screen.getByLabelText("Attribute"), "corrosion");
    await user.click(screen.getByRole("button", { name: "Apply" }));

    expect(onUpdate).toHaveBeenCalledWith(
      expect.objectContaining({
        rules: [
          expect.objectContaining({
            type: "gradient",
            expression: expect.stringContaining("corrosion"),
          }),
        ],
      })
    );
  });

  it("calls onFinish from primary footer button when onSaveGlobal is absent", async () => {
    const user = userEvent.setup();
    const group = makeRuleGroup({ rules: [] });
    const onFinish = vi.fn();
    renderDrawer(group, { onFinish });

    const finishButtons = screen.getAllByRole("button", { name: "Finish" });
    await user.click(finishButtons[finishButtons.length - 1]!);
    expect(onFinish).toHaveBeenCalledTimes(1);
  });

  it("renders read-only global rules without reorder handles", () => {
    const rule = makeRule({ id: "r-locked", name: "Locked" });
    const group = makeRuleGroup({ isGlobal: true, rules: [rule] });
    renderDrawer(group);

    expect(screen.getByDisplayValue("Locked")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Reorder rule" })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Add rule" })).toBeDisabled();
  });

  it("disables edit, duplicate and delete on a library group's rules, with the reason", () => {
    const rule = makeRule({ id: "r-locked", name: "Locked" });
    const group = makeRuleGroup({ isGlobal: true, rules: [rule] });
    renderDrawer(group);

    for (const name of ["Edit rule", "Duplicate rule", "Delete rule"]) {
      expect(screen.getByRole("button", { name })).toBeDisabled();
    }
    expect(screen.queryByRole("button", { name: "Edit rule name" })).not.toBeInTheDocument();
    expect(
      document.querySelectorAll('[data-disabled-reason="Edit in the Rule Library"]').length
    ).toBeGreaterThanOrEqual(3);
  });

  it("opens the Rule Library from a library group", async () => {
    const navigate = vi.fn();
    const rule = makeRule({ id: "r-locked", name: "Locked" });
    const group = makeRuleGroup({ isGlobal: true, rules: [rule] });
    mockNavigation.current = { navigate };
    renderWithProviders(
      <RecoilRoot>
        <RuleGroupDrawer ruleGroup={group} onUpdate={vi.fn()} onFinish={vi.fn()} embedded />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    await userEvent.click(screen.getByRole("button", { name: "Open Rule Library" }));
    expect(navigate).toHaveBeenCalledWith("ruleLibrary");
    mockNavigation.current = undefined;
  });

  it("prefills new expression rule from last sibling rule", async () => {
    const existing = makeRule({
      expression: "pressure > 1",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "CURRENT_VALUE",
        },
      ],
    });
    const group = makeRuleGroup({ rules: [existing] });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer ruleGroup={group} onUpdate={vi.fn()} onFinish={vi.fn()} embedded />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    await userEvent.click(screen.getByRole("button", { name: "Add expression" }));
    expect(screen.getByDisplayValue("Rule 2")).toBeInTheDocument();
    expect(screen.getByLabelText("Property")).toHaveValue("pressure");
  });

  it("duplicates rule with property bindings and opens duplicated editor", async () => {
    const user = userEvent.setup();
    const rule = makeRule({
      id: "r-bind",
      name: "Bound rule",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "CURRENT_VALUE",
        },
      ],
    });
    const group = makeRuleGroup({ rules: [rule] });
    const onUpdate = vi.fn();
    renderDrawer(group, { onUpdate });

    await user.click(screen.getByRole("button", { name: "Duplicate rule" }));
    expect(onUpdate).toHaveBeenCalledWith(
      expect.objectContaining({
        rules: expect.arrayContaining([
          expect.objectContaining({ id: "r-bind" }),
          expect.objectContaining({
            name: "Bound rule (copy)",
            propertyBinding: [expect.objectContaining({ property: "pressure" })],
          }),
        ]),
      })
    );
  });

  it("remaps rule priorities after deleting one of multiple rules", async () => {
    const user = userEvent.setup();
    const rules = [
      makeRule({ id: "r1", name: "First", priority: 0 }),
      makeRule({ id: "r2", name: "Second", priority: 1 }),
    ];
    const group = makeRuleGroup({ rules });
    const onUpdate = vi.fn();
    renderDrawer(group, { onUpdate });

    const deleteButtons = screen.getAllByRole("button", { name: "Delete rule" });
    await user.click(deleteButtons[0]!);
    expect(onUpdate).toHaveBeenLastCalledWith(
      expect.objectContaining({
        rules: [expect.objectContaining({ id: "r2", priority: 0 })],
      })
    );
  });

  it("keeps a library group's scope unchanged when the same resource is picked again", async () => {
    mockIsSuperUser.mockReturnValue(true);
    const group = makeRuleGroup({ name: "Lib", rules: [], tags: ["ts-new"] });
    const onUpdate = vi.fn();
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer
          ruleGroup={group}
          onUpdate={onUpdate}
          onFinish={vi.fn()}
          onSaveGlobal={vi.fn().mockResolvedValue(undefined)}
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    await userEvent.click(screen.getAllByTestId("resource-autocomplete-stub")[0]);
    for (const [next] of onUpdate.mock.calls) {
      expect(next.tags).toEqual(["ts-new"]);
    }
  });

  it("clears expandRuleId editor state via onEditClosed after cancel", async () => {
    const user = userEvent.setup();
    const rule = makeRule({ id: "expand-close", name: "Expand close" });
    const group = makeRuleGroup({ rules: [rule] });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupDrawer
          ruleGroup={group}
          onUpdate={vi.fn()}
          onFinish={vi.fn()}
          expandRuleId="expand-close"
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    expect(screen.getByRole("button", { name: "Apply" })).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.queryByRole("button", { name: "Apply" })).not.toBeInTheDocument();
  });
});

describe("EditableInput", () => {
  it("commits value on blur when changed", async () => {
    const onValueChange = vi.fn();
    renderWithProviders(<EditableInput value="Alpha" onValueChange={onValueChange} />, {
      mockClient: createMockCogniteClient(),
    });

    const input = screen.getByDisplayValue("Alpha");
    await userEvent.clear(input);
    await userEvent.type(input, "Beta");
    await userEvent.tab();

    expect(onValueChange).toHaveBeenCalledWith("Beta");
  });

  it("reverts on Escape without calling onValueChange", async () => {
    const onValueChange = vi.fn();
    renderWithProviders(<EditableInput value="Alpha" onValueChange={onValueChange} />, {
      mockClient: createMockCogniteClient(),
    });

    const input = screen.getByDisplayValue("Alpha");
    fireEvent.change(input, { target: { value: "Beta" } });
    fireEvent.keyDown(input, { key: "Escape" });

    expect(screen.getByDisplayValue("Alpha")).toBeInTheDocument();
    expect(onValueChange).not.toHaveBeenCalled();
  });

  it("commits on Enter key", async () => {
    const onValueChange = vi.fn();
    renderWithProviders(<EditableInput value="Alpha" onValueChange={onValueChange} />, {
      mockClient: createMockCogniteClient(),
    });

    const input = screen.getByDisplayValue("Alpha");
    await userEvent.clear(input);
    await userEvent.type(input, "Gamma{Enter}");

    expect(onValueChange).toHaveBeenCalledWith("Gamma");
  });

  it("does not call onValueChange on blur when value is unchanged", async () => {
    const onValueChange = vi.fn();
    renderWithProviders(<EditableInput value="Alpha" onValueChange={onValueChange} />, {
      mockClient: createMockCogniteClient(),
    });

    const input = screen.getByDisplayValue("Alpha");
    await userEvent.click(input);
    await userEvent.tab();

    expect(onValueChange).not.toHaveBeenCalled();
  });

  it("focuses input when pencil button is clicked", async () => {
    renderWithProviders(<EditableInput value="Alpha" onValueChange={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    const input = screen.getByDisplayValue("Alpha");
    const pencil = screen.getByRole("button", { name: "Edit name" });
    await userEvent.click(pencil);
    expect(document.activeElement).toBe(input);
  });
});

describe("RuleDisplay", () => {
  it("renders rule name and opens edit form when Edit is clicked", async () => {
    const rule = makeRule({ name: "High pressure", expression: "pressure > 100" });
    const onUpdate = vi.fn();
    const onDelete = vi.fn();

    renderWithProviders(<RuleDisplay rule={rule} onUpdate={onUpdate} onDelete={onDelete} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByDisplayValue("High pressure")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Edit rule" }));
    expect(screen.getByRole("button", { name: "Apply" })).toBeInTheDocument();
  });

  it("calls onDelete when delete is clicked", async () => {
    const rule = makeRule({ name: "Rule A" });
    const onDelete = vi.fn();

    renderWithProviders(<RuleDisplay rule={rule} onUpdate={vi.fn()} onDelete={onDelete} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByRole("button", { name: "Delete rule" }));
    expect(onDelete).toHaveBeenCalledTimes(1);
  });

  it("calls onDuplicate when duplicate button is present", async () => {
    const rule = makeRule({ name: "Rule A" });
    const onDuplicate = vi.fn();

    renderWithProviders(
      <RuleDisplay rule={rule} onUpdate={vi.fn()} onDelete={vi.fn()} onDuplicate={onDuplicate} />,
      { mockClient: createMockCogniteClient() }
    );

    await userEvent.click(screen.getByRole("button", { name: "Duplicate rule" }));
    expect(onDuplicate).toHaveBeenCalledWith(rule);
  });

  it("opens gradient editor for gradient rule type", async () => {
    const rule = makeRule({
      type: "gradient",
      expression: "0 <= corrosion <= 100",
      gradient: "linear-gradient(90deg, #000 0%, #fff 100%)",
      output: {
        fill: "linear-gradient(90deg, #000 0%, #fff 100%)",
        colorScale: ["#000", "#fff"],
        colorDomain: [0, 1],
      },
    });
    const onUpdate = vi.fn();
    const onDelete = vi.fn();

    renderWithProviders(<RuleDisplay rule={rule} onUpdate={onUpdate} onDelete={onDelete} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByRole("button", { name: "Edit rule" }));
    expect(screen.getByLabelText("Attribute")).toBeInTheDocument();
  });

  it("shows no scope on a rule: scope belongs to the group", () => {
    const rule = makeRule({ name: "Scoped", expression: "pressure > 1" });
    renderWithProviders(<RuleDisplay rule={rule} onUpdate={vi.fn()} onDelete={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.queryByText("Tag:")).not.toBeInTheDocument();
  });

  it("cancels gradient rule edit without calling onUpdate", async () => {
    const user = userEvent.setup();
    const rule = makeRule({
      type: "gradient",
      expression: "0 <= corrosion <= 100",
      gradient: "linear-gradient(90deg, #000 0%, #fff 100%)",
      output: {
        fill: "linear-gradient(90deg, #000 0%, #fff 100%)",
        colorScale: ["#000", "#fff"],
        colorDomain: [0, 1],
      },
    });
    const onUpdate = vi.fn();

    renderWithProviders(<RuleDisplay rule={rule} onUpdate={onUpdate} onDelete={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await user.click(screen.getByRole("button", { name: "Edit rule" }));
    expect(screen.getByLabelText("Attribute")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Cancel" }));
    expect(onUpdate).not.toHaveBeenCalled();
    expect(screen.queryByLabelText("Attribute")).not.toBeInTheDocument();
  });

  it("updates gradient rule when Apply is clicked in editor", async () => {
    const user = userEvent.setup();
    const rule = makeRule({
      id: "grad-1",
      type: "gradient",
      expression: "0 <= corrosion <= 100",
      gradient: "linear-gradient(90deg, #000 0%, #fff 100%)",
      output: {
        fill: "linear-gradient(90deg, #000 0%, #fff 100%)",
        colorScale: ["#000", "#fff"],
        colorDomain: [0, 1],
      },
    });
    const onUpdate = vi.fn();

    renderWithProviders(<RuleDisplay rule={rule} onUpdate={onUpdate} onDelete={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await user.click(screen.getByRole("button", { name: "Edit rule" }));
    await user.clear(screen.getByLabelText("Attribute"));
    await user.type(screen.getByLabelText("Attribute"), "thickness");
    await user.click(screen.getByRole("button", { name: "Apply" }));

    expect(onUpdate).toHaveBeenCalledWith(
      expect.objectContaining({
        id: "grad-1",
        expression: expect.stringContaining("thickness"),
      })
    );
  });

  it("opens editor when expandRuleId matches rule id", () => {
    const rule = makeRule({
      id: "auto-expand",
      name: "AI rule",
      expression: "pressure > 1",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "CURRENT_VALUE",
        },
      ],
    });

    renderWithProviders(
      <RuleDisplay
        rule={rule}
        expandRuleId="auto-expand"
        onUpdate={vi.fn()}
        onDelete={vi.fn()}
        onEditClosed={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByRole("button", { name: "Apply" })).toBeInTheDocument();
  });

  it("updates rule name inline from readout", async () => {
    const user = userEvent.setup();
    const rule = makeRule({ name: "Inline name" });
    const onUpdate = vi.fn();

    renderWithProviders(<RuleDisplay rule={rule} onUpdate={onUpdate} onDelete={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    const nameInput = screen.getByDisplayValue("Inline name");
    await user.clear(nameInput);
    await user.type(nameInput, "Renamed");
    await user.tab();
    expect(onUpdate).toHaveBeenCalledWith(expect.objectContaining({ name: "Renamed" }));
  });

  it("calls onEditClosed after saving edited rule", async () => {
    const user = userEvent.setup();
    const rule = makeRule({
      id: "edit-close",
      name: "Close after save",
      expression: "pressure > 1",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "CURRENT_VALUE",
        },
      ],
    });
    const onEditClosed = vi.fn();

    renderWithProviders(
      <RuleDisplay
        rule={rule}
        expandRuleId="edit-close"
        onUpdate={vi.fn()}
        onDelete={vi.fn()}
        onEditClosed={onEditClosed}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await user.click(screen.getByRole("button", { name: "Apply" }));
    expect(onEditClosed).toHaveBeenCalled();
  });
});

describe("RuleForm", () => {
  it("renders new rule form with apply and cancel", async () => {
    const onDone = vi.fn();
    const onCancel = vi.fn();

    renderWithProviders(<RuleForm defaultName="New rule" onDone={onDone} onCancel={onCancel} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByRole("button", { name: "Apply" })).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(onCancel).toHaveBeenCalled();
  });

  it("prefills from existing single-value rule", () => {
    const rule = makeRule({
      name: "High pressure",
      expression: "pressure > 100",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "CURRENT_VALUE",
        },
      ],
    });

    renderWithProviders(<RuleForm existingRule={rule} onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByDisplayValue("High pressure")).toBeInTheDocument();
  });

  it("collapses expanded condition when Collapse is clicked", async () => {
    renderWithProviders(<RuleForm defaultName="New rule" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByRole("button", { name: "Collapse" })).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Collapse" }));
    expect(screen.queryByRole("button", { name: "Collapse" })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Edit condition" })).toBeInTheDocument();
  });

  it("re-expands collapsed condition from summary row", async () => {
    renderWithProviders(<RuleForm defaultName="New rule" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByRole("button", { name: "Collapse" }));
    await userEvent.click(screen.getByRole("button", { name: "Edit condition" }));
    expect(screen.getByRole("button", { name: "Collapse" })).toBeInTheDocument();
  });

  it("adds a second condition row", async () => {
    renderWithProviders(<RuleForm defaultName="New rule" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByRole("button", { name: "Add condition" }));
    expect(screen.getByRole("button", { name: "Edit condition" })).toBeInTheDocument();
    expect(screen.getByText("Condition 2")).toBeInTheDocument();
  });

  it("has no per-rule scope switch: scope is chosen for the whole group", () => {
    renderWithProviders(
      <RuleForm
        defaultName="Scoped"
        selectedShape={{
          id: "shape-1",
          overlapGroupSize: 1,
          linkedResourceCount: 1,
          resourceExternalId: "asset-1",
          resourceType: "asset",
        }}
        onDone={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.queryByRole("button", { name: "This tag" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "All tags" })).not.toBeInTheDocument();
    expect(screen.queryByText("Scope")).not.toBeInTheDocument();
  });

  it("prefills OR combinator from existing multi-condition rule", () => {
    const rule = makeRule({
      expression: "pressure > 10 or temperature > 50",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "CURRENT_VALUE",
        },
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "temperature",
          extractor: "CURRENT_VALUE",
        },
      ],
    });

    renderWithProviders(<RuleForm existingRule={rule} onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByRole("button", { name: "OR" })).toHaveAttribute("type", "primary");
  });

  it("prefills between operator from existing rule expression", async () => {
    const rule = makeRule({
      expression: "pressure >= 10 and pressure <= 20",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "CURRENT_VALUE",
        },
      ],
    });

    renderWithProviders(<RuleForm existingRule={rule} onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByRole("button", { name: "Edit condition" }));
    expect(screen.getByLabelText("Min (inclusive)")).toBeInTheDocument();
    expect(screen.getByLabelText("Max (inclusive)")).toBeInTheDocument();
  });

  it("switches combinator to OR for multi-condition rules", async () => {
    renderWithProviders(<RuleForm defaultName="Multi" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByRole("button", { name: "Add condition" }));
    await userEvent.click(screen.getByRole("button", { name: "OR" }));
    expect(screen.getByRole("button", { name: "OR" })).toHaveAttribute("type", "primary");
  });

  it("applies between operator with min and max values", async () => {
    const onDone = vi.fn();
    renderWithProviders(<RuleForm defaultName="Between" onDone={onDone} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.type(screen.getByLabelText("Property"), "pressure");
    await userEvent.click(screen.getByTitle("between"));
    await userEvent.type(screen.getByLabelText("Min (inclusive)"), "10");
    await userEvent.type(screen.getByLabelText("Max (inclusive)"), "20");
    await userEvent.click(screen.getByRole("button", { name: "Apply" }));

    expect(onDone).toHaveBeenCalledWith(
      expect.objectContaining({
        expression: expect.stringMatching(/pressure >= 10 and pressure <= 20/),
      })
    );
  });

  it("removes a second condition from summary row delete button", async () => {
    renderWithProviders(<RuleForm defaultName="New rule" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByRole("button", { name: "Add condition" }));
    expect(screen.getByText("Condition 2")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Remove condition" }));
    expect(screen.queryByText("Condition 2")).not.toBeInTheDocument();
  });

  it("shows Discard changes label in embedded mode", () => {
    renderWithProviders(
      <RuleForm defaultName="Embedded" embedded onDone={vi.fn()} onCancel={vi.fn()} />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByRole("button", { name: "Discard changes" })).toBeInTheDocument();
  });

  it("hands an edited rule back without any scope", async () => {
    const rule = makeRule({
      name: "Scoped edit",
      expression: "pressure > 5",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "CURRENT_VALUE",
        },
      ],
    });
    const onDone = vi.fn();
    renderWithProviders(<RuleForm existingRule={rule} embedded onDone={onDone} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByRole("button", { name: "Edit condition" }));
    await userEvent.click(screen.getByRole("button", { name: "Update rule" }));
    expect(onDone).toHaveBeenCalledTimes(1);
    expect(onDone.mock.calls[0]).toHaveLength(1);
  });
  it("disables Apply when explicit save is in progress", () => {
    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => {
          set(explicitSaveInProgressAtom, true);
        }}
      >
        <RuleForm defaultName="Saving" onDone={vi.fn()} />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByRole("button", { name: "Apply" })).toBeDisabled();
  });

  it("parses quoted string values from existing rules", async () => {
    const rule = makeRule({
      expression: 'status == "open"',
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "status",
          extractor: "NAME",
        },
      ],
    });
    renderWithProviders(<RuleForm existingRule={rule} onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "Edit condition" }));
    expect(screen.getByLabelText("Value")).toHaveValue("open");
  });

  it("parses not-equal operator from existing rules", async () => {
    const rule = makeRule({
      expression: "status != closed",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "status",
          extractor: "NAME",
        },
      ],
    });
    renderWithProviders(<RuleForm existingRule={rule} onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "Edit condition" }));
    expect(screen.getByTitle("not equal to")).toHaveAttribute("type", "primary");
  });

  it("keeps Apply disabled for between operator with only min value", async () => {
    renderWithProviders(<RuleForm defaultName="Between partial" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.type(screen.getByLabelText("Property"), "pressure");
    await userEvent.click(screen.getByTitle("between"));
    await userEvent.type(screen.getByLabelText("Min (inclusive)"), "10");
    expect(screen.getByRole("button", { name: "Apply" })).toBeDisabled();
  });

  it("keeps Apply disabled for between operator with only max value", async () => {
    renderWithProviders(<RuleForm defaultName="Between partial max" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.type(screen.getByLabelText("Property"), "pressure");
    await userEvent.click(screen.getByTitle("between"));
    await userEvent.type(screen.getByLabelText("Max (inclusive)"), "20");
    expect(screen.getByRole("button", { name: "Apply" })).toBeDisabled();
  });

  it("renders Apply without cancel when onCancel is omitted", () => {
    renderWithProviders(<RuleForm defaultName="No cancel" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByRole("button", { name: "Apply" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Cancel" })).not.toBeInTheDocument();
  });

  it("applies relation COUNT rule when threshold is set", async () => {
    const user = userEvent.setup();
    useRelationPropertiesQueryMock.mockImplementation((_space, externalId) => {
      if (externalId === "WorkOrder") {
        return {
          data: [{ identifier: "status", dmDisplayName: "Status", category: "scalar" }],
          isLoading: false,
          error: null,
        };
      }
      return {
        data: [
          {
            identifier: "workOrders",
            dmDisplayName: "Work Orders",
            category: "reverse_direct",
            reverseInfo: {
              space: "sp_enterprise",
              externalId: "WorkOrder",
              version: "v1",
              property: "asset",
            },
          },
        ],
        isLoading: false,
        error: null,
      };
    });

    const onDone = vi.fn();
    renderWithProviders(<RuleForm defaultName="Relation count" onDone={onDone} />, {
      mockClient: createMockCogniteClient(),
    });

    const propertySelect = screen.getByLabelText("Property");
    await user.click(within(propertySelect).getByRole("button"));
    await user.click(screen.getByRole("option", { name: "→ Work Orders" }));

    await waitFor(() => {
      expect(screen.getByText("Relation Rule")).toBeInTheDocument();
    });

    const thresholdInput = screen.getByLabelText("Threshold value");
    await user.clear(thresholdInput);
    await user.type(thresholdInput, "2");
    await user.click(screen.getByRole("button", { name: "Apply" }));

    expect(onDone).toHaveBeenCalledWith(
      expect.objectContaining({
        expression: expect.stringMatching(/workOrders_count > 2/),
        propertyBinding: expect.arrayContaining([
          expect.objectContaining({
            property: "workOrders",
            relationType: "reverse_direct",
          }),
        ]),
      })
    );
  });

  it("keeps Apply disabled for ANY relation until filter property and value are set", async () => {
    const user = userEvent.setup();
    useRelationPropertiesQueryMock.mockImplementation((_space, externalId) => {
      if (externalId === "WorkOrder") {
        return {
          data: [{ identifier: "status", dmDisplayName: "Status", category: "scalar" }],
          isLoading: false,
          error: null,
        };
      }
      return {
        data: [
          {
            identifier: "workOrders",
            dmDisplayName: "Work Orders",
            category: "reverse_direct",
            reverseInfo: {
              space: "sp_enterprise",
              externalId: "WorkOrder",
              version: "v1",
              property: "asset",
            },
          },
        ],
        isLoading: false,
        error: null,
      };
    });

    renderWithProviders(<RuleForm defaultName="Relation any" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    const propertySelect = screen.getByLabelText("Property");
    await user.click(within(propertySelect).getByRole("button"));
    await user.click(screen.getByRole("option", { name: "→ Work Orders" }));

    await waitFor(() => {
      expect(screen.getByText("Relation Rule")).toBeInTheDocument();
    });

    await user.click(screen.getByRole("button", { name: "Count — number of related instances" }));
    await user.click(
      screen.getByRole("option", { name: "Any where — at least one matches the filter" })
    );

    const applyBtn = screen.getByRole("button", { name: "Apply" });
    expect(applyBtn).toBeDisabled();

    await user.click(screen.getByRole("button", { name: "Select a property to filter on" }));
    await user.click(screen.getByRole("option", { name: "Status" }));
    await user.type(screen.getByLabelText("Filter value"), "open");
    expect(applyBtn).not.toBeDisabled();
  });

  it("prefills existing relation COUNT rule for editing", async () => {
    useRelationPropertiesQueryMock.mockImplementation((_space, externalId) => {
      if (externalId === "WorkOrder") {
        return {
          data: [{ identifier: "status", dmDisplayName: "Status", category: "scalar" }],
          isLoading: false,
          error: null,
        };
      }
      return {
        data: [
          {
            identifier: "workOrders",
            dmDisplayName: "Work Orders",
            category: "reverse_direct",
            reverseInfo: {
              space: "sp_enterprise",
              externalId: "WorkOrder",
              version: "v1",
              property: "asset",
            },
          },
        ],
        isLoading: false,
        error: null,
      };
    });

    const rule = makeRule({
      name: "Relation rule",
      expression: "workOrders_count > 3",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "workOrders",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: {
            space: "sp_enterprise",
            externalId: "WorkOrder",
            version: "v1",
          },
          relationLinkProperty: "asset",
        },
      ],
    });

    renderWithProviders(<RuleForm existingRule={rule} onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByRole("button", { name: "Edit condition" }));
    expect(screen.getByLabelText("Threshold value")).toHaveValue("3");
    expect(screen.getByText("Relation Rule")).toBeInTheDocument();
  });

  it("parses legacy between expression with && combinator", async () => {
    const rule = makeRule({
      expression: "pressure >= 10 && pressure <= 20",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "CURRENT_VALUE",
        },
      ],
    });
    renderWithProviders(<RuleForm existingRule={rule} onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "Edit condition" }));
    expect(screen.getByLabelText("Min (inclusive)")).toHaveValue("10");
    expect(screen.getByLabelText("Max (inclusive)")).toHaveValue("20");
  });

  it("parses single-quoted string values from existing rules", async () => {
    const rule = makeRule({
      expression: "status == 'open'",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "status",
          extractor: "NAME",
        },
      ],
    });
    renderWithProviders(<RuleForm existingRule={rule} onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "Edit condition" }));
    expect(screen.getByLabelText("Value")).toHaveValue("open");
  });

  it("parses timeseries latest_value binding", async () => {
    const rule = makeRule({
      expression: "latest_value > 5",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteTimeSeries",
          version: "v1",
          property: "latest_value",
          extractor: "CURRENT_VALUE",
        },
      ],
    });
    renderWithProviders(<RuleForm existingRule={rule} onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "Edit condition" }));
    const propertySelect = screen.getByLabelText("Property");
    expect(within(propertySelect).getByRole("button")).toHaveTextContent("Latest value");
  });

  it("switches combinator to AND for multi-condition rules", async () => {
    renderWithProviders(<RuleForm defaultName="Multi AND" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "Add condition" }));
    await userEvent.click(screen.getByRole("button", { name: "AND" }));
    expect(screen.getByRole("button", { name: "AND" })).toHaveAttribute("type", "primary");
  });

  it("applies relation MIN rule with threshold", async () => {
    const user = userEvent.setup();
    mockWorkOrderRelationProperties();
    const onDone = vi.fn();
    renderWithProviders(<RuleForm defaultName="Relation min" onDone={onDone} />, {
      mockClient: createMockCogniteClient(),
    });

    const propertySelect = screen.getByLabelText("Property");
    await user.click(within(propertySelect).getByRole("button"));
    await user.click(screen.getByRole("option", { name: "→ Work Orders" }));
    await waitFor(() => expect(screen.getByText("Relation Rule")).toBeInTheDocument());

    await user.click(screen.getByRole("button", { name: "Count — number of related instances" }));
    await user.click(
      screen.getByRole("option", { name: "Min — minimum property value across related instances" })
    );
    await user.clear(screen.getByLabelText("Threshold value"));
    await user.type(screen.getByLabelText("Threshold value"), "1");
    await user.click(screen.getByRole("button", { name: "Apply" }));

    expect(onDone).toHaveBeenCalledWith(
      expect.objectContaining({
        expression: expect.stringMatching(/workOrders_min > 1/),
      })
    );
  });

  it("applies relation ALL_WHERE rule with filter", async () => {
    const user = userEvent.setup();
    mockWorkOrderRelationProperties();
    const onDone = vi.fn();
    renderWithProviders(<RuleForm defaultName="Relation all" onDone={onDone} />, {
      mockClient: createMockCogniteClient(),
    });

    const propertySelect = screen.getByLabelText("Property");
    await user.click(within(propertySelect).getByRole("button"));
    await user.click(screen.getByRole("option", { name: "→ Work Orders" }));
    await waitFor(() => expect(screen.getByText("Relation Rule")).toBeInTheDocument());

    await user.click(screen.getByRole("button", { name: "Count — number of related instances" }));
    await user.click(
      screen.getByRole("option", { name: "All where — every instance matches the filter" })
    );
    await user.click(screen.getByRole("button", { name: "Select a property to filter on" }));
    await user.click(screen.getByRole("option", { name: "Status" }));
    await user.type(screen.getByLabelText("Filter value"), "closed");
    await user.click(screen.getByRole("button", { name: "Apply" }));

    expect(onDone).toHaveBeenCalledWith(
      expect.objectContaining({
        expression: expect.stringMatching(/workOrders_all == true/),
        propertyBinding: expect.arrayContaining([
          expect.objectContaining({ relationFilterCondition: expect.stringContaining("status") }),
        ]),
      })
    );
  });

  it("applies relation NONE_WHERE rule with filter", async () => {
    const user = userEvent.setup();
    mockWorkOrderRelationProperties();
    const onDone = vi.fn();
    renderWithProviders(<RuleForm defaultName="Relation none" onDone={onDone} />, {
      mockClient: createMockCogniteClient(),
    });

    const propertySelect = screen.getByLabelText("Property");
    await user.click(within(propertySelect).getByRole("button"));
    await user.click(screen.getByRole("option", { name: "→ Work Orders" }));
    await waitFor(() => expect(screen.getByText("Relation Rule")).toBeInTheDocument());

    await user.click(screen.getByRole("button", { name: "Count — number of related instances" }));
    await user.click(
      screen.getByRole("option", {
        name: "None where — none match (else / if-not branch)",
      })
    );
    await user.click(screen.getByRole("button", { name: "Select a property to filter on" }));
    await user.click(screen.getByRole("option", { name: "Status" }));
    await user.type(screen.getByLabelText("Filter value"), "open");
    await user.click(screen.getByRole("button", { name: "Apply" }));

    expect(onDone).toHaveBeenCalledWith(
      expect.objectContaining({
        expression: expect.stringMatching(/workOrders_none == true/),
      })
    );
  });

  it("changes relation threshold operator before apply", async () => {
    const user = userEvent.setup();
    mockWorkOrderRelationProperties();
    const onDone = vi.fn();
    renderWithProviders(<RuleForm defaultName="Relation threshold op" onDone={onDone} />, {
      mockClient: createMockCogniteClient(),
    });

    const propertySelect = screen.getByLabelText("Property");
    await user.click(within(propertySelect).getByRole("button"));
    await user.click(screen.getByRole("option", { name: "→ Work Orders" }));
    await waitFor(() => expect(screen.getByText("Relation Rule")).toBeInTheDocument());

    const thresholdButtons = screen.getAllByTitle("less than or equal to");
    await user.click(thresholdButtons[thresholdButtons.length - 1]!);
    await user.clear(screen.getByLabelText("Threshold value"));
    await user.type(screen.getByLabelText("Threshold value"), "4");
    await user.click(screen.getByRole("button", { name: "Apply" }));

    expect(onDone).toHaveBeenCalledWith(
      expect.objectContaining({
        expression: expect.stringMatching(/workOrders_count <= 4/),
      })
    );
  });

  it("keeps Apply disabled for COUNT relation with partial filter only", async () => {
    const user = userEvent.setup();
    mockWorkOrderRelationProperties();
    renderWithProviders(<RuleForm defaultName="Partial filter" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    const propertySelect = screen.getByLabelText("Property");
    await user.click(within(propertySelect).getByRole("button"));
    await user.click(screen.getByRole("option", { name: "→ Work Orders" }));
    await waitFor(() => expect(screen.getByText("Relation Rule")).toBeInTheDocument());

    await user.click(screen.getByRole("button", { name: "Select a property to filter on" }));
    await user.click(screen.getByRole("option", { name: "Status" }));
    expect(screen.getByRole("button", { name: "Apply" })).toBeDisabled();
  });

  it("expands collapsed condition from summary edit icon", async () => {
    renderWithProviders(<RuleForm defaultName="Summary edit" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "Collapse" }));
    await userEvent.click(screen.getByRole("button", { name: "Edit condition" }));
    expect(screen.getByRole("button", { name: "Collapse" })).toBeInTheDocument();
  });

  it("removes second condition from collapsed summary delete button", async () => {
    renderWithProviders(<RuleForm defaultName="Summary delete" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "Add condition" }));
    await userEvent.click(screen.getByRole("button", { name: "Collapse" }));
    const removeButtons = screen.getAllByRole("button", { name: "Remove condition" });
    await userEvent.click(removeButtons[removeButtons.length - 1]!);
    expect(screen.queryByText("Condition 2")).not.toBeInTheDocument();
  });

  it("updates rule style via style selector stub", async () => {
    const user = userEvent.setup();
    const onDone = vi.fn();
    renderWithProviders(<RuleForm defaultName="Styled" onDone={onDone} />, {
      mockClient: createMockCogniteClient(),
    });

    await user.type(screen.getByLabelText("Property"), "pressure");
    await user.type(screen.getByLabelText("Value"), "1");
    await user.click(screen.getByTestId("style-selector-stub"));
    await user.click(screen.getByRole("button", { name: "Apply" }));

    expect(onDone).toHaveBeenCalledWith(
      expect.objectContaining({
        output: expect.objectContaining({ fill: "#ff0000", stroke: "#00ff00" }),
      })
    );
  });

  it("parses reversed between bounds into a single between row", async () => {
    const rule = makeRule({
      expression: "pressure <= 20 and pressure >= 10",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "CURRENT_VALUE",
        },
      ],
    });
    renderWithProviders(<RuleForm existingRule={rule} onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "Edit condition" }));
    expect(screen.getByLabelText("Min (inclusive)")).toHaveValue("10");
    expect(screen.getByLabelText("Max (inclusive)")).toHaveValue("20");
  });

  it("parses file view bindings into File data source", async () => {
    const rule = makeRule({
      expression: 'name == "report.pdf"',
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteFile",
          version: "v1",
          property: "name",
          extractor: "NAME",
        },
      ],
    });
    renderWithProviders(<RuleForm existingRule={rule} onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "Edit condition" }));
    const dataSource = screen.getByLabelText("Data source");
    expect(within(dataSource).getByRole("button")).toHaveTextContent("File");
  });

  it("starts a new rule on the selected shape's kind of data, without locking it", async () => {
    renderWithProviders(
      <RuleForm
        defaultName="Prefilled source"
        selectedShape={{
          id: "shape-ts",
          instanceType: "Time Series",
          overlapGroupSize: 1,
          linkedResourceCount: 1,
          resourceExternalId: "ts-1",
          resourceType: "timeseries",
        }}
        onDone={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    const dataSource = screen.getByLabelText("Data source");
    await waitFor(() => {
      expect(within(dataSource).getByRole("button")).toHaveTextContent("Time Series");
    });
    expect(within(dataSource).getByRole("button")).toBeEnabled();
  });

  it("applies relation NOT_ALL_WHERE rule with filter", async () => {
    const user = userEvent.setup();
    mockWorkOrderRelationProperties();
    const onDone = vi.fn();
    renderWithProviders(<RuleForm defaultName="Relation not all" onDone={onDone} />, {
      mockClient: createMockCogniteClient(),
    });

    const propertySelect = screen.getByLabelText("Property");
    await user.click(within(propertySelect).getByRole("button"));
    await user.click(screen.getByRole("option", { name: "→ Work Orders" }));
    await waitFor(() => expect(screen.getByText("Relation Rule")).toBeInTheDocument());

    await user.click(screen.getByRole("button", { name: "Count — number of related instances" }));
    await user.click(
      screen.getByRole("option", {
        name: "Not all where — at least one does not match (else)",
      })
    );
    await user.click(screen.getByRole("button", { name: "Select a property to filter on" }));
    await user.click(screen.getByRole("option", { name: "Status" }));
    await user.type(screen.getByLabelText("Filter value"), "open");
    await user.click(screen.getByRole("button", { name: "Apply" }));

    expect(onDone).toHaveBeenCalledWith(
      expect.objectContaining({
        expression: expect.stringMatching(/workOrders_all == false/),
      })
    );
  });

  it("expands collapsed condition when summary row is clicked", async () => {
    renderWithProviders(<RuleForm defaultName="Summary click" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "Collapse" }));
    await userEvent.click(screen.getByText(/Asset > \(incomplete\)/));
    expect(screen.getByRole("button", { name: "Collapse" })).toBeInTheDocument();
  });

  it("removes collapsed second condition from summary delete button", async () => {
    renderWithProviders(<RuleForm defaultName="Collapsed delete" onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "Add condition" }));
    await userEvent.click(screen.getByRole("button", { name: "Collapse" }));
    const removeButtons = screen.getAllByRole("button", { name: "Remove condition" });
    await userEvent.click(removeButtons[removeButtons.length - 1]!);
    expect(screen.queryByText("Condition 2")).not.toBeInTheDocument();
  });

  it("ignores unknown instance type when auto-selecting data source", () => {
    renderWithProviders(
      <RuleForm
        defaultName="Unknown instance"
        selectedShape={{
          id: "shape-unknown",
          instanceType: "NotARealViewKey",
          overlapGroupSize: 1,
          linkedResourceCount: 1,
        }}
        onDone={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    const dataSource = screen.getByLabelText("Data source");
    expect(within(dataSource).getByRole("button")).toHaveTextContent("Asset");
  });

  it("parses strict equality operator from existing rules", async () => {
    const rule = makeRule({
      expression: "pressure === 10",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "CURRENT_VALUE",
        },
      ],
    });
    renderWithProviders(<RuleForm existingRule={rule} onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "Edit condition" }));
    expect(screen.getByTitle("equal to")).toHaveAttribute("type", "primary");
    expect(screen.getByLabelText("Value")).toHaveValue("10");
  });

  it("applies relation MAX rule with threshold", async () => {
    const user = userEvent.setup();
    mockWorkOrderRelationProperties();
    const onDone = vi.fn();
    renderWithProviders(<RuleForm defaultName="Relation max" onDone={onDone} />, {
      mockClient: createMockCogniteClient(),
    });

    const propertySelect = screen.getByLabelText("Property");
    await user.click(within(propertySelect).getByRole("button"));
    await user.click(screen.getByRole("option", { name: "→ Work Orders" }));
    await waitFor(() => expect(screen.getByText("Relation Rule")).toBeInTheDocument());

    await user.click(screen.getByRole("button", { name: "Count — number of related instances" }));
    await user.click(
      screen.getByRole("option", { name: "Max — maximum property value across related instances" })
    );
    await user.clear(screen.getByLabelText("Threshold value"));
    await user.type(screen.getByLabelText("Threshold value"), "99");
    await user.click(screen.getByRole("button", { name: "Apply" }));

    expect(onDone).toHaveBeenCalledWith(
      expect.objectContaining({
        expression: expect.stringMatching(/workOrders_max > 99/),
      })
    );
  });
});

describe("GradientRuleForm", () => {
  it("applies gradient rule on finish", async () => {
    const onDone = vi.fn();
    renderWithProviders(<GradientRuleForm onDone={onDone} onCancel={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByRole("button", { name: "Apply" }));
    expect(onDone).toHaveBeenCalled();
  });

  it("calls onCancel from cancel button", async () => {
    const onCancel = vi.fn();
    renderWithProviders(<GradientRuleForm onDone={vi.fn()} onCancel={onCancel} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(onCancel).toHaveBeenCalled();
  });

  it("updates attribute and min/max inputs", async () => {
    const onDone = vi.fn();
    renderWithProviders(<GradientRuleForm onDone={onDone} onCancel={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.clear(screen.getByLabelText("Attribute"));
    await userEvent.type(screen.getByLabelText("Attribute"), "corrosion");
    await userEvent.clear(screen.getByLabelText("Min"));
    await userEvent.type(screen.getByLabelText("Min"), "0");
    await userEvent.clear(screen.getByLabelText("Max"));
    await userEvent.type(screen.getByLabelText("Max"), "100");
    await userEvent.click(screen.getByRole("button", { name: "Add binding" }));
    await userEvent.click(screen.getByRole("button", { name: "Apply" }));

    expect(onDone).toHaveBeenCalledWith(
      expect.objectContaining({
        expression: expect.stringContaining("corrosion"),
        propertyBinding: expect.arrayContaining([
          expect.objectContaining({ space: "cdf_cdm", view: "CogniteAsset" }),
        ]),
      })
    );
  });

  it("shows disabled metadata placeholder for non-METADATA extractors", async () => {
    renderWithProviders(<GradientRuleForm onDone={vi.fn()} onCancel={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByRole("button", { name: "Add binding" }));
    expect(screen.getByLabelText("Metadata key")).toBeDisabled();
  });

  it("disables Apply when explicit save is in progress", () => {
    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => {
          set(explicitSaveInProgressAtom, true);
        }}
      >
        <GradientRuleForm onDone={vi.fn()} onCancel={vi.fn()} />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByRole("button", { name: "Apply" })).toBeDisabled();
  });

  it("prefills attribute and bounds from existing gradient rule", () => {
    const rule = makeRule({
      type: "gradient",
      expression: "0 <= corrosion <= 100",
      gradient: "linear-gradient(90deg, #000 0%, #fff 100%)",
      output: {
        fill: "linear-gradient(90deg, #000 0%, #fff 100%)",
        colorScale: ["#000", "#fff"],
        colorDomain: [0, 1],
      },
    });

    renderWithProviders(
      <GradientRuleForm existingRule={rule} onDone={vi.fn()} onCancel={vi.fn()} />,
      {
        mockClient: createMockCogniteClient(),
      }
    );

    expect(screen.getByLabelText("Attribute")).toHaveValue("corrosion");
    expect(screen.getByLabelText("Min")).toHaveValue("0");
    expect(screen.getByLabelText("Max")).toHaveValue("100");
  });

  it("updates gradient from color picker stub", async () => {
    const user = userEvent.setup();
    const onDone = vi.fn();
    renderWithProviders(<GradientRuleForm onDone={onDone} onCancel={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await user.click(screen.getByTestId("gradient-color-picker-stub"));
    await user.click(screen.getByRole("button", { name: "Apply" }));

    expect(onDone).toHaveBeenCalledWith(
      expect.objectContaining({
        gradient: "linear-gradient(90deg, #111 0%, #eee 100%)",
      })
    );
  });

  it("applies gradient without cancel button when onCancel omitted", async () => {
    const user = userEvent.setup();
    const onDone = vi.fn();
    renderWithProviders(<GradientRuleForm onDone={onDone} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.queryByRole("button", { name: "Cancel" })).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Apply" }));
    expect(onDone).toHaveBeenCalled();
  });

  it("enables metadata key input when binding extractor is METADATA", async () => {
    const user = userEvent.setup();
    renderWithProviders(<GradientRuleForm onDone={vi.fn()} onCancel={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await user.click(screen.getByRole("button", { name: "Add binding" }));
    const extractorSelect = screen.getByLabelText("Binding extractor");
    await user.click(within(extractorSelect).getByRole("button"));
    await user.click(screen.getByRole("option", { name: "Metadata" }));
    const metadataInput = screen.getByLabelText("Metadata key");
    expect(metadataInput).not.toBeDisabled();
    await user.type(metadataInput, "source");
    expect(metadataInput).toHaveValue("source");
  });

  it("removes an optional property binding row", async () => {
    const user = userEvent.setup();
    renderWithProviders(<GradientRuleForm onDone={vi.fn()} onCancel={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await user.click(screen.getByRole("button", { name: "Add binding" }));
    expect(screen.getByPlaceholderText("Instance space (e.g. cdf_cdm)")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Remove binding" }));
    expect(screen.queryByPlaceholderText("Instance space (e.g. cdf_cdm)")).not.toBeInTheDocument();
  });

  it("applies gradient with metadata property binding", async () => {
    const user = userEvent.setup();
    const onDone = vi.fn();
    renderWithProviders(<GradientRuleForm onDone={onDone} onCancel={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await user.click(screen.getByRole("button", { name: "Add binding" }));
    const extractorSelect = screen.getByLabelText("Binding extractor");
    await user.click(within(extractorSelect).getByRole("button"));
    await user.click(screen.getByRole("option", { name: "Metadata" }));
    await user.type(screen.getByLabelText("Metadata key"), "unit");
    await user.click(screen.getByRole("button", { name: "Apply" }));

    expect(onDone).toHaveBeenCalledWith(
      expect.objectContaining({
        propertyBinding: expect.arrayContaining([
          expect.objectContaining({ extractor: "METADATA", subExtractor: "unit" }),
        ]),
      })
    );
  });
});
