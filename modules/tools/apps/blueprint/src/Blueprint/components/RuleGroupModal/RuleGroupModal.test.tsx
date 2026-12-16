import {
  LIBRARY_SCOPE_REASON,
  type RuleGroupScopeChange,
  SPECIFIC_SCOPE_EMPTY_REASON,
} from "@/Blueprint/components/RuleGroupScopeEditor/scope-draft";
import { activeBlueprintAtom } from "@/Blueprint/state";
import type { RuleGroup } from "@/Blueprint/typings";
import { makeBlueprintDefinition, makeRuleGroup } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { fireEvent, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { RecoilRoot } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { RuleGroupModal, type RuleGroupModalApplyMeta } from "./RuleGroupModal";

const mockDispatchBlueprintClientTool = vi.fn();

// Consumed via direct hook import; stubbed so test can control superuser permission flag.
vi.mock("@/Blueprint/hooks/useIsSuperUser", () => ({
  useIsSuperUser: vi.fn(() => false),
}));

// Direct service collaborator has no injection seam; stub prevents live agent client instantiation.
vi.mock("@/services/atlas-agent/atlasAgent", () => ({
  AtlasAgentService: vi.fn(),
}));

// Collaborator is a static import with no injection seam; stubbed to spy on tool dispatch calls.
vi.mock("@/Blueprint/agent/blueprintToolHandlers", () => ({
  dispatchBlueprintClientTool: (...args: unknown[]) => mockDispatchBlueprintClientTool(...args),
}));

import { useIsSuperUser } from "@/Blueprint/hooks/useIsSuperUser";
import { AtlasAgentService } from "@/services/atlas-agent/atlasAgent";

const aiPreviewPayload = {
  type: "blueprintActionPreview",
  actionType: "createRuleGroup",
  preview: { name: "High risk assets", assignTarget: "all" },
  pendingAction: {
    kind: "createRuleGroup",
    name: "High risk assets",
    assignTarget: "all",
    rules: [
      {
        name: "Red when critical",
        expression: "criticalRisk > 5",
        fill: "#ef4444",
        propertyBinding: {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "criticalRisk",
          extractor: "VALUE",
        },
      },
    ],
  },
};

// Child drawer components; stubbed to isolate modal dialog workflow without drawer dependencies.
vi.mock("@/Blueprint/RuleGroupDrawer/RuleGroupDrawer", () => ({
  EditableInput: ({
    value,
    onValueChange,
  }: {
    value: string;
    onValueChange: (v: string) => void;
  }) => (
    <input
      aria-label="Rule group name"
      value={value}
      onChange={(e) => onValueChange(e.target.value)}
    />
  ),
  RuleGroupDrawer: () => <div data-testid="rule-group-drawer-stub" />,
}));

const draftGroup = makeRuleGroup({ id: "rg-draft", name: "Draft group" });

type OnApplyFn = (
  group: RuleGroup,
  scopeChange: RuleGroupScopeChange | undefined,
  meta: RuleGroupModalApplyMeta
) => void;

// The resource search talks to CDF; a stub hands back the resource typed into it.
vi.mock("@/Blueprint/ResourceAutoComplete", () => ({
  ResourceAutoComplete: ({
    placeholder,
    setSelectedResource,
  }: {
    placeholder: string;
    setSelectedResource: (r: { externalId: string; name?: string }) => void;
  }) => (
    <input
      placeholder={placeholder}
      onKeyDown={(e) => {
        if (e.key === "Enter") {
          setSelectedResource({ externalId: (e.target as HTMLInputElement).value });
        }
      }}
    />
  ),
}));

function aiModalDefaults() {
  return {
    sdk: createMockCogniteClient(),
    agentId: "agent-1",
    buildContextPreamble: () => "blueprint context",
    defaultExpandAi: true,
  };
}

async function runAiGenerateFlow(prompt = "Color asset shapes red when criticalRisk > 5") {
  await userEvent.type(screen.getByPlaceholderText(/Color asset shapes red/i), prompt);
  await userEvent.click(screen.getByRole("button", { name: "Generate" }));
}

function renderModal(
  overrides?: Partial<{
    visible: boolean;
    isNew: boolean;
    onApply: OnApplyFn;
    onClose: () => void;
    onSaveGlobal: (group: RuleGroup) => Promise<void> | void;
    sdk: ReturnType<typeof createMockCogniteClient> | null;
    agentId: string | undefined;
    buildContextPreamble: ((intent: string) => string) | undefined;
    defaultExpandAi: boolean;
    hasEditAccess: boolean;
    draftGroup: RuleGroup;
  }>
) {
  const onApply = overrides?.onApply ?? vi.fn<OnApplyFn>();
  const onClose = overrides?.onClose ?? vi.fn<() => void>();
  const onSaveGlobal = overrides?.onSaveGlobal;
  const group = overrides?.draftGroup ?? draftGroup;
  const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });

  return {
    onApply,
    onClose,
    onSaveGlobal,
    ...renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <RuleGroupModal
          visible={overrides?.visible ?? true}
          onClose={onClose}
          draftGroup={group}
          isNew={overrides?.isNew ?? true}
          onApply={onApply}
          onSaveGlobal={onSaveGlobal}
          hasEditAccess={overrides?.hasEditAccess ?? true}
          sdk={overrides?.sdk ?? null}
          agentId={overrides?.agentId}
          buildContextPreamble={overrides?.buildContextPreamble}
          defaultExpandAi={overrides?.defaultExpandAi}
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    ),
  };
}

describe("RuleGroupModal", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(useIsSuperUser).mockReturnValue(false);
    mockDispatchBlueprintClientTool.mockResolvedValue({
      data: [aiPreviewPayload],
    });
    vi.mocked(AtlasAgentService).mockImplementation(function (_sdk, _agentId, config) {
      return {
        sendMessageStreaming: vi.fn(async () => {
          if (config?.routeClientTool) {
            await config.routeClientTool("createRuleGroup", {}, {});
          }
        }),
      };
    });
  });

  it("renders create title for new groups", () => {
    renderModal({ isNew: true });
    expect(screen.getByRole("heading", { name: "Create rule group" })).toBeInTheDocument();
    expect(screen.getByTestId("rule-group-drawer-stub")).toBeInTheDocument();
  });

  it("disables apply when group name is empty", async () => {
    renderModal({ isNew: true });
    await userEvent.clear(screen.getByLabelText("Rule group name"));
    expect(screen.getByRole("button", { name: "Create rule group" })).toBeDisabled();
  });

  it("calls onApply and onClose when applying a valid new group", async () => {
    const { onApply, onClose } = renderModal({ isNew: true });
    await userEvent.click(screen.getByRole("button", { name: "Create rule group" }));
    // Nothing selected on the canvas: a new group starts as "All", which also writes the
    // explicit assignments older app versions read.
    expect(onApply).toHaveBeenCalledWith(
      expect.objectContaining({ name: "Draft group", tags: [] }),
      { spreadToAll: true },
      expect.objectContaining({ isNew: true })
    );
    expect(onClose).toHaveBeenCalled();
  });

  it("shows AI error when SDK is missing", async () => {
    renderModal({
      sdk: null,
      agentId: "agent-1",
      buildContextPreamble: () => "context",
    });

    const aiToggle = screen.queryByLabelText("Expand AI section");
    if (aiToggle) {
      await userEvent.click(aiToggle);
    }
    const generateBtn = screen.queryByRole("button", { name: "Generate" });
    if (generateBtn) {
      await userEvent.click(generateBtn);
      expect(screen.getByText(/AI is not available/i)).toBeInTheDocument();
    }
  });

  it("calls onClose from cancel button", async () => {
    const { onClose } = renderModal();
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(onClose).toHaveBeenCalled();
  });

  it("renders edit title and save label for existing groups", () => {
    renderModal({ isNew: false });
    expect(screen.getByRole("heading", { name: "Edit rule group" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Save rule group" })).toBeInTheDocument();
  });

  it("calls onSaveGlobal instead of onApply when saving to library", async () => {
    const onSaveGlobal = vi.fn();
    const onApply = vi.fn<OnApplyFn>();
    const { onClose } = renderModal({ onSaveGlobal, onApply, isNew: true });
    await userEvent.click(screen.getByRole("button", { name: "Save to Library" }));
    expect(onSaveGlobal).toHaveBeenCalledWith(
      expect.objectContaining({ name: "Draft group", isGlobal: true })
    );
    expect(onApply).not.toHaveBeenCalled();
    expect(onClose).toHaveBeenCalled();
  });

  it("shows global library toggle for super users", () => {
    vi.mocked(useIsSuperUser).mockReturnValue(true);
    renderModal({ isNew: false });
    expect(screen.getByText("Add to global library")).toBeInTheDocument();
  });

  it("hides AI section when edit access is disabled", () => {
    renderModal({
      sdk: createMockCogniteClient(),
      agentId: "agent-1",
      buildContextPreamble: () => "context",
      hasEditAccess: false,
    });
    expect(screen.queryByText(/Describe your rule with AI/i)).not.toBeInTheDocument();
    expect(screen.getByText(/Build rules manually/i)).toBeInTheDocument();
  });

  it("toggles AI section expand and collapse", async () => {
    renderModal({
      sdk: createMockCogniteClient(),
      agentId: "agent-1",
      buildContextPreamble: () => "context",
      defaultExpandAi: false,
    });
    expect(screen.queryByPlaceholderText(/Color asset shapes red/i)).not.toBeInTheDocument();
    await userEvent.click(screen.getByLabelText("Expand AI section"));
    expect(screen.getByPlaceholderText(/Color asset shapes red/i)).toBeInTheDocument();
    await userEvent.click(screen.getByLabelText("Collapse AI section"));
    expect(screen.queryByPlaceholderText(/Color asset shapes red/i)).not.toBeInTheDocument();
  });

  describe("AI generate flow", () => {
    it("runs AI generate success path and updates draft group name", async () => {
      renderModal(aiModalDefaults());
      await runAiGenerateFlow();

      await waitFor(() => {
        expect(screen.getByDisplayValue("High risk assets")).toBeInTheDocument();
      });
      expect(screen.queryByText(/did not return a creatable rule group/i)).not.toBeInTheDocument();
    });

    it("applies generated rules with aiMeta when creating rule group", async () => {
      const { onApply } = renderModal({ ...aiModalDefaults(), isNew: true });
      await runAiGenerateFlow();

      await waitFor(() => {
        expect(screen.getByDisplayValue("High risk assets")).toBeInTheDocument();
      });
      await userEvent.click(screen.getByRole("button", { name: "Create rule group" }));

      expect(onApply).toHaveBeenCalledWith(
        expect.objectContaining({ name: "High risk assets", tags: [] }),
        { spreadToAll: true },
        expect.objectContaining({
          isNew: true,
          aiMeta: expect.objectContaining({ assignTarget: "all" }),
        })
      );
    });

    it("shows generation error when agent streaming fails", async () => {
      vi.mocked(AtlasAgentService).mockImplementation(function () {
        return {
          sendMessageStreaming: vi.fn(async () => {
            throw new Error("Agent unavailable");
          }),
        };
      });

      renderModal(aiModalDefaults());
      await runAiGenerateFlow();

      await waitFor(() => {
        expect(screen.getByText(/Agent unavailable/i)).toBeInTheDocument();
      });
    });

    it("shows generic error when streaming throws a non-Error value", async () => {
      vi.mocked(AtlasAgentService).mockImplementation(function () {
        return {
          sendMessageStreaming: vi.fn(async () => {
            throw "network down";
          }),
        };
      });

      renderModal(aiModalDefaults());
      await runAiGenerateFlow();

      await waitFor(() => {
        expect(screen.getByText("Generation failed.")).toBeInTheDocument();
      });
    });

    it("aborts AI generate without showing an error", async () => {
      let resolveStreaming: (() => void) | undefined;
      vi.mocked(AtlasAgentService).mockImplementation(function (_sdk, _agentId, config) {
        return {
          sendMessageStreaming: vi.fn(
            () =>
              new Promise<void>((resolve) => {
                resolveStreaming = resolve;
                void config?.routeClientTool?.("createRuleGroup", {}, {});
              })
          ),
        };
      });

      renderModal(aiModalDefaults());
      await runAiGenerateFlow();

      expect(screen.getByText(/Generating rule/i)).toBeInTheDocument();
      const cancelButtons = screen.getAllByRole("button", { name: "Cancel" });
      const aiCancel = cancelButtons.find((btn) => !btn.hasAttribute("disabled"));
      await userEvent.click(aiCancel!);

      resolveStreaming?.();
      await waitFor(() => {
        expect(screen.queryByText(/Generating rule/i)).not.toBeInTheDocument();
      });
      expect(screen.queryByText(/Generation failed/i)).not.toBeInTheDocument();
      expect(screen.queryByText(/Agent unavailable/i)).not.toBeInTheDocument();
    });

    it("shows error when assistant returns no creatable preview", async () => {
      mockDispatchBlueprintClientTool.mockResolvedValue({
        data: [{ type: "blueprintActionPreview", actionType: "assignRuleGroup" }],
      });

      renderModal(aiModalDefaults());
      await runAiGenerateFlow();

      await waitFor(() => {
        expect(screen.getByText(/did not return a creatable rule group/i)).toBeInTheDocument();
      });
    });

    it("shows error when tool handler returns no preview data", async () => {
      mockDispatchBlueprintClientTool.mockResolvedValue(null);

      renderModal(aiModalDefaults());
      await runAiGenerateFlow();

      await waitFor(() => {
        expect(screen.getByText(/did not return a creatable rule group/i)).toBeInTheDocument();
      });
    });

    it("uses draft group name when preview omits a name", async () => {
      mockDispatchBlueprintClientTool.mockResolvedValue({
        data: [
          {
            ...aiPreviewPayload,
            preview: { assignTarget: "all" },
            pendingAction: aiPreviewPayload.pendingAction,
          },
        ],
      });

      renderModal(aiModalDefaults());
      await runAiGenerateFlow();

      await waitFor(() => {
        expect(screen.getByDisplayValue("Draft group")).toBeInTheDocument();
      });
    });

    it("saves to library after AI generation when onSaveGlobal is provided", async () => {
      const onSaveGlobal = vi.fn();
      const onApply = vi.fn<OnApplyFn>();
      const { onClose } = renderModal({
        ...aiModalDefaults(),
        onSaveGlobal,
        onApply,
        isNew: true,
      });

      await runAiGenerateFlow();
      await waitFor(() => {
        expect(screen.getByDisplayValue("High risk assets")).toBeInTheDocument();
      });

      await userEvent.click(screen.getByRole("button", { name: "Save to Library" }));

      expect(onSaveGlobal).toHaveBeenCalledWith(
        expect.objectContaining({ name: "High risk assets", isGlobal: true })
      );
      expect(onApply).not.toHaveBeenCalled();
      expect(onClose).toHaveBeenCalled();
    });

    it("blocks modal close while AI is loading", async () => {
      let resolveStreaming: (() => void) | undefined;
      vi.mocked(AtlasAgentService).mockImplementation(function () {
        return {
          sendMessageStreaming: vi.fn(
            () =>
              new Promise<void>((resolve) => {
                resolveStreaming = resolve;
              })
          ),
        };
      });

      const { onClose } = renderModal(aiModalDefaults());
      await runAiGenerateFlow();

      expect(screen.getByText(/Generating rule/i)).toBeInTheDocument();
      const modalFooter = document.querySelector('[data-cogs-stub="ModalFooter"]');
      expect(
        within(modalFooter as HTMLElement).getByRole("button", { name: "Cancel" })
      ).toBeDisabled();

      resolveStreaming?.();
      await waitFor(() => {
        expect(screen.queryByText(/Generating rule/i)).not.toBeInTheDocument();
      });
      expect(onClose).not.toHaveBeenCalled();
    });
  });

  describe("Applies to", () => {
    it("is shown before saving, starting at All for a new group with nothing selected", () => {
      renderModal({ isNew: true });
      const editor = screen.getByTestId("rule-group-scope-editor");
      expect(within(editor).getByRole("radio", { name: /^All/ })).toBeChecked();
    });

    it("saves a specific scope as the group's tags", async () => {
      const { onApply } = renderModal({ isNew: true });
      await userEvent.click(screen.getByRole("radio", { name: "Specific" }));
      // Specific with nothing chosen would be "all": it can't be created like that.
      expect(screen.getByText(SPECIFIC_SCOPE_EMPTY_REASON)).toBeInTheDocument();
      expect(screen.getByRole("button", { name: "Create rule group" })).toBeDisabled();
      const search = screen.getAllByPlaceholderText(/Search (assets|time series) to add/)[0]!;
      fireEvent.change(search, { target: { value: "pump-1" } });
      fireEvent.keyDown(search, { key: "Enter" });
      await userEvent.click(screen.getByRole("button", { name: "Create rule group" }));
      expect(onApply).toHaveBeenCalledWith(
        expect.objectContaining({ tags: ["pump-1"] }),
        { unlinkedShapeKeys: [] },
        expect.objectContaining({ isNew: true })
      );
    });

    it("opens an edited group on its saved scope and keeps it", async () => {
      const { onApply } = renderModal({
        isNew: false,
        draftGroup: makeRuleGroup({ id: "rg-draft", name: "Draft group", tags: ["ts-9"] }),
      });
      expect(screen.getByRole("radio", { name: "Specific" })).toBeChecked();
      expect(screen.getByText("ts-9")).toBeInTheDocument();
      await userEvent.click(screen.getByRole("button", { name: "Save rule group" }));
      expect(onApply).toHaveBeenCalledWith(
        expect.objectContaining({ tags: ["ts-9"] }),
        { unlinkedShapeKeys: [] },
        expect.objectContaining({ isNew: false })
      );
    });

    it("is read-only on a library group inside a blueprint", async () => {
      const { onApply } = renderModal({
        isNew: false,
        draftGroup: makeRuleGroup({ id: "rg-draft", name: "Library", isGlobal: true, tags: ["a"] }),
      });
      expect(screen.getByText(LIBRARY_SCOPE_REASON)).toBeInTheDocument();
      for (const radio of screen.getAllByRole("radio")) expect(radio).toBeDisabled();
      await userEvent.click(screen.getByRole("button", { name: "Save rule group" }));
      // Its scope is left exactly as it was.
      expect(onApply).toHaveBeenCalledWith(
        expect.objectContaining({ tags: ["a"] }),
        undefined,
        expect.anything()
      );
    });

    it("stays read-only on a library group for a superuser inside a blueprint", () => {
      vi.mocked(useIsSuperUser).mockReturnValue(true);
      renderModal({
        isNew: false,
        draftGroup: makeRuleGroup({ id: "rg-draft", name: "Library", isGlobal: true, tags: ["a"] }),
      });
      expect(screen.getByText(LIBRARY_SCOPE_REASON)).toBeInTheDocument();
      expect(screen.getByRole("radio", { name: "Specific" })).toBeDisabled();
    });

    it("shows the AI's specific target before the group is created", async () => {
      mockDispatchBlueprintClientTool.mockResolvedValue({
        data: [
          {
            ...aiPreviewPayload,
            preview: {
              name: "High risk assets",
              assignTarget: "specific",
              assignResourceExternalIds: ["pump-7"],
            },
          },
        ],
      });
      const { onApply } = renderModal({ ...aiModalDefaults(), isNew: true });
      await runAiGenerateFlow();
      await waitFor(() => expect(screen.getByText("pump-7")).toBeInTheDocument());
      expect(screen.getByRole("radio", { name: "Specific" })).toBeChecked();
      await userEvent.click(screen.getByRole("button", { name: "Create rule group" }));
      expect(onApply).toHaveBeenCalledWith(
        expect.objectContaining({ tags: ["pump-7"] }),
        { unlinkedShapeKeys: [] },
        expect.objectContaining({ isNew: true })
      );
    });
  });
});
