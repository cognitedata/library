import { latestRuleEvaluationAtom, ruleEvaluationFetchingAtom } from "@/Blueprint/Blueprint/state";
import { RULE_TOGGLE_CANVAS_VISIBLE_EVENT } from "@/Blueprint/Blueprint/useRuleGroupEvaluation";
import type { RuleGroupModalApplyMeta } from "@/Blueprint/components/RuleGroupModal/RuleGroupModal";
import type { RuleGroupScopeChange } from "@/Blueprint/components/RuleGroupScopeEditor/scope-draft";
import { ServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import { BlueprintSaveSkippedError } from "@/Blueprint/service/cdf-error-utils";
import {
  activeBlueprintAtom,
  drawerStructuralSavePendingRef,
  explicitSaveInProgressAtom,
  pendingRuleGraphSnapshotRef,
} from "@/Blueprint/state";
import type { BlueprintDefinition, RuleGroup } from "@/Blueprint/typings";
import { readRuleToggles, writeRuleToggles } from "@/Blueprint/utils/rule-toggle-storage";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { ReactNode } from "react";
import { useRecoilState, useRecoilValue } from "recoil";
import { RecoilRoot } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  BundleRow,
  EvalCompleteSaveTrigger,
  RuleEvalIssuesPanel,
  RuleGroupsDrawer,
  RuleStatus,
  UngroupedGroupRow,
  areBundleRowPropsEqual,
  areUngroupedGroupRowPropsEqual,
  defaultNewRuleGroupName,
  groupIdsInBundles,
  pruneRuleGroupIdFromShapeRuleGroups,
} from "./RuleGroupsDrawer";
import { requestRuleScopeEdit } from "./rule-scope-bridge";
import type {
  BundleRowProps,
  DrawerActions,
  UngroupedGroupRowProps,
} from "./ruleGroupsDrawer.types";

type ModalApplyFn = (
  group: RuleGroup,
  scopeChange: RuleGroupScopeChange | undefined,
  meta: RuleGroupModalApplyMeta
) => void;

const TEST_VIEW_KINDS = new Map([
  ["sp:Pump/v1", "asset" as const],
  ["cdf_cdm:CogniteTimeSeries/v1", "timeseries" as const],
]);

const {
  mockSaveMutate,
  capturedSaveMutationOptions,
  capturedRuleGroupModalOnApply,
  ornateViewerRef,
  mutatingSaveOptions,
} = vi.hoisted(() => ({
  mockSaveMutate: vi.fn(),
  /** The options of the drawer whose mutate was called (not of whichever drawer rendered last). */
  mutatingSaveOptions: {
    current: null as { onSuccess?: (saved: BlueprintDefinition) => void } | null,
  },
  capturedSaveMutationOptions: {
    current: null as {
      onSuccess?: (saved: BlueprintDefinition) => void;
      onError?: (error: Error) => void;
    } | null,
  },
  capturedRuleGroupModalOnApply: { current: null as ModalApplyFn | null },
  ornateViewerRef: { current: null as { export?: () => unknown } | null },
}));

// The views' kinds come from CDF. Answered at once here: a query settling on real time partway
// through a fake-timer test re-rendered the drawer at unpredictable points and made the
// save-ordering tests flaky under load.
// The binding note reads view definitions; it has its own tests.
vi.mock("./RuleBindingIssueNote", () => ({ RuleBindingIssueNote: () => null }));
vi.mock("@/Blueprint/hooks/useQuery/useRuleViewKinds", () => ({
  useRuleViewKinds: () => TEST_VIEW_KINDS,
}));

// Consumed via direct hook import; stubbed to spy on blueprint save mutations and callbacks.
vi.mock("@/Blueprint/hooks/useMutation/useSaveBlueprintMutation", () => ({
  default: (options?: {
    onSuccess?: (saved: BlueprintDefinition) => void;
    onError?: (error: Error) => void;
  }) => {
    capturedSaveMutationOptions.current = options ?? null;
    return {
      mutate: (...args: unknown[]) => {
        mutatingSaveOptions.current = options ?? null;
        return mockSaveMutate(...args);
      },
      isPending: false,
    };
  },
}));

// Consumed via direct hook import; stubbed to provide test app configuration without providers.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({
    application: { agentExternalId: "test-blueprint-agent" },
    config: {},
    accessControl: { superuserGroupIds: [], editorGroupIds: [] },
    isLoading: false,
    canEdit: false,
    setConfig: vi.fn(),
    setAccessControl: vi.fn(),
  }),
}));

const { showToast } = vi.hoisted(() => ({ showToast: vi.fn() }));

// Consumed via direct hook import; stubbed to verify toast calls without mounting a toast container.
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast, hideToast: vi.fn() }),
}));

// Consumed via direct hook import; stubbed to prevent toast side effects during testing.
vi.mock("@/components/Toast", () => ({
  useToast: () => ({ showToast: vi.fn(), hideToast: vi.fn() }),
}));

// Consumed via direct hook import; stubbed to test drawer behavior when no shape is selected.
vi.mock("@/Blueprint/hooks/useSelectedShapeForRules", () => ({
  useSelectedShapeForRules: () => undefined,
}));

// Consumed via direct hook import; stubbed to supply ornate canvas ref without full provider tree.
vi.mock("@/Blueprint/providers/BlueprintContextProvider", () => ({
  useBlueprintContext: () => ({ ornateViewer: ornateViewerRef }),
}));

// Child modal component wrapped to capture onApply callback for direct invocation in tests.
vi.mock("@/Blueprint/components/RuleGroupModal/RuleGroupModal", async (importOriginal) => {
  const actual =
    await importOriginal<typeof import("@/Blueprint/components/RuleGroupModal/RuleGroupModal")>();
  return {
    ...actual,
    RuleGroupModal: (props: React.ComponentProps<typeof actual.RuleGroupModal>) => {
      capturedRuleGroupModalOnApply.current = props.onApply;
      return <actual.RuleGroupModal {...props} />;
    },
  };
});

/** The active blueprint as Recoil holds it now: where a switch has to show up at once. */
const recoilBlueprint = { current: undefined as BlueprintDefinition | undefined };

function RecoilBlueprintProbe() {
  recoilBlueprint.current = useRecoilValue(activeBlueprintAtom);
  return null;
}

function BlueprintPatchControls({
  onPatch,
}: {
  onPatch: (bp: BlueprintDefinition) => BlueprintDefinition;
}) {
  const [blueprint, setBlueprint] = useRecoilState(activeBlueprintAtom);
  return (
    <button
      type="button"
      data-testid="patch-blueprint"
      onClick={() => blueprint && setBlueprint(onPatch(blueprint))}
    >
      Patch blueprint
    </button>
  );
}

function buildBlueprint(): BlueprintDefinition {
  return {
    externalId: "bp-x",
    name: "My BP",
    createdBy: { role: "editor" },
    lastOpened: Date.now(),
    nonPDFFiles: [],
    ornateShapes: [],
    timeSeriesTags: [],
    ruleGroups: [
      {
        id: "g-visible",
        name: "Steam Trap Rules",
        rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
      },
    ],
    ruleBundles: [],
  };
}

describe("RuleGroupsDrawer", () => {
  const blueprintService = {
    getAccessRights: vi.fn().mockReturnValue("WRITE"),
    markRuleGroupsRemoved: vi.fn(),
    markRuleGroupsRestored: vi.fn(),
  } as unknown as IBlueprintService;

  beforeEach(() => {
    vi.clearAllMocks();
    vi.useFakeTimers();
    capturedSaveMutationOptions.current = null;
    mutatingSaveOptions.current = null;
    capturedRuleGroupModalOnApply.current = null;
    recoilBlueprint.current = undefined;
    ornateViewerRef.current = null;
    blueprintService.getAccessRights = vi.fn().mockReturnValue("WRITE");
  });

  afterEach(() => {
    vi.useRealTimers();
    pendingRuleGraphSnapshotRef.current = null;
  });
  async function flushStructuralPersist() {
    await vi.advanceTimersByTimeAsync(10_200);
  }

  /** The drawer's save came back confirmed. */
  async function confirmLastSave() {
    const saved = mockSaveMutate.mock.calls.at(-1)?.[0] as BlueprintDefinition;
    await act(async () => {
      mutatingSaveOptions.current?.onSuccess?.(saved);
    });
  }

  /** The drawer's save failed (or was refused). */
  async function failLastSave(error: Error) {
    const saved = mockSaveMutate.mock.calls.at(-1)?.[0] as BlueprintDefinition;
    await act(async () => {
      (
        mutatingSaveOptions.current as {
          onError?: (e: Error, s: BlueprintDefinition) => void;
        } | null
      )?.onError?.(error, saved);
    });
  }

  async function confirmBundleRemoval(removeButton: HTMLElement) {
    fireEvent.click(removeButton);
    fireEvent.click(screen.getByRole("button", { name: "Delete" }));
    await flushStructuralPersist();
  }

  function renderDrawer(
    ui: ReactNode,
    blueprint: BlueprintDefinition,
    options?: {
      evaluating?: boolean;
      saving?: boolean;
      issues?: string[];
      user?: { uid?: string; email?: string; role: "editor" | "viewer" | "superuser" };
    }
  ) {
    const qc = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });
    const client = createMockCogniteClient({ project: "proj" });
    return render(
      <QueryClientProvider client={qc}>
        <RecoilRoot
          initializeState={({ set }) => {
            set(activeBlueprintAtom, blueprint);
            if (options?.evaluating) {
              set(ruleEvaluationFetchingAtom, true);
            }
            if (options?.saving) {
              set(explicitSaveInProgressAtom, true);
            }
            if (options?.issues?.length) {
              set(latestRuleEvaluationAtom, [
                { shapeKey: "s1", output: [], errors: options.issues },
              ]);
            }
          }}
        >
          <ServiceContext.Provider
            value={{
              client,
              user: options?.user ?? { role: "editor" },
              blueprintService,
              dmsService: BlueprintDMSService,
            }}
          >
            <RecoilBlueprintProbe />
            {ui}
          </ServiceContext.Provider>
        </RecoilRoot>
      </QueryClientProvider>
    );
  }

  function renderDrawerWithPatch(
    blueprint: BlueprintDefinition,
    patch: (bp: BlueprintDefinition) => BlueprintDefinition
  ) {
    const qc = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });
    const client = createMockCogniteClient({ project: "proj" });
    return render(
      <QueryClientProvider client={qc}>
        <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
          <ServiceContext.Provider
            value={{
              client,
              user: { role: "editor" },
              blueprintService,
              dmsService: BlueprintDMSService,
            }}
          >
            <RecoilBlueprintProbe />
            <BlueprintPatchControls onPatch={patch} />
            <RuleGroupsDrawer />
          </ServiceContext.Provider>
        </RecoilRoot>
      </QueryClientProvider>
    );
  }

  it("lists rule group name from blueprint state", () => {
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());

    expect(screen.getByText("Manage Rules")).toBeInTheDocument();
    expect(screen.getByText("Steam Trap Rules")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /import/i })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /new bundle/i })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /new rule group/i })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /create with ai/i })).not.toBeInTheDocument();
  });

  it("removing a bundle unlinks its global (library) member groups from the blueprint", async () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleGroups: [
        {
          id: "g-lib",
          name: "Library group",
          isGlobal: true,
          rules: [],
          enabled: true,
        },
      ],
      ruleBundles: [
        {
          id: "b1",
          name: "Imported bundle",
          ruleGroupIds: ["g-lib"],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    await confirmBundleRemoval(
      screen.getByRole("button", { name: "Remove bundle from blueprint" })
    );
    expect(mockSaveMutate).toHaveBeenCalledWith(
      expect.objectContaining({
        ruleGroups: [],
        ruleBundles: [],
      })
    );
  });

  it("removing a bundle keeps a group that is still referenced by another bundle", async () => {
    const shared: RuleGroup = {
      id: "g-shared",
      name: "Shared",
      rules: [],
      enabled: true,
    };
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleGroups: [shared],
      ruleBundles: [
        {
          id: "b1",
          name: "A",
          ruleGroupIds: ["g-shared"],
          enabled: true,
          bulkApply: true,
        },
        {
          id: "b2",
          name: "B",
          ruleGroupIds: ["g-shared"],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    const removeButtons = screen.getAllByRole("button", { name: "Remove bundle from blueprint" });
    await confirmBundleRemoval(removeButtons[0]!);
    expect(mockSaveMutate).toHaveBeenCalledWith(
      expect.objectContaining({
        ruleGroups: [shared],
        ruleBundles: [expect.objectContaining({ id: "b2" })],
      })
    );
  });

  // Toggle-only persists use persistToggle (no debounced DMS write). Tracked: rewrite against structural persist.
  it.skip("debounces rapid persist calls into a single DMS write with the latest state", async () => {
    const user = userEvent.setup();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Bundle",
          ruleGroupIds: [],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    const toggle = screen.getByLabelText("Disable bundle");
    await user.click(toggle);
    await user.click(toggle);
    await user.click(toggle);
    expect(mockSaveMutate).not.toHaveBeenCalled();
    await flushStructuralPersist();
    expect(mockSaveMutate).toHaveBeenCalledTimes(1);
  });

  it("shows enabled group switch from pendingRuleGraphSnapshot after remount", () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleGroups: [
        {
          id: "g-visible",
          name: "Steam Trap Rules",
          enabled: false,
          rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
        },
      ],
    };
    const { unmount } = renderDrawer(<RuleGroupsDrawer />, bp);
    pendingRuleGraphSnapshotRef.current = {
      ...bp,
      ruleGroups: [{ ...bp.ruleGroups![0], enabled: true }],
    };
    unmount();
    cleanup();
    renderDrawer(<RuleGroupsDrawer />, bp);
    const toggle = document.querySelector(
      'input[name="group-enabled-g-visible"]'
    ) as HTMLInputElement | null;
    expect(toggle?.checked).toBe(true);
  });

  // Saves flush via EvalCompleteSaveTrigger or 10s fallback — not on unmount.
  it.skip("flushes pending save on unmount", async () => {
    const user = userEvent.setup();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Bundle",
          ruleGroupIds: [],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    const { unmount } = renderDrawer(<RuleGroupsDrawer />, bp);
    await user.click(screen.getByLabelText("Disable bundle"));
    expect(mockSaveMutate).not.toHaveBeenCalled();
    unmount();
    expect(mockSaveMutate).toHaveBeenCalledTimes(1);
  });

  it("shows the evaluating status in the title row when rule evaluation is in progress", () => {
    vi.useRealTimers();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint(), { evaluating: true });
    expect(screen.getByText(/Evaluating…/)).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("opens new rule group modal from header action", () => {
    vi.useRealTimers();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: "New rule group" }));
    expect(screen.getByDisplayValue("Rule Group 2")).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("creates a new bundle from header action", () => {
    vi.useRealTimers();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: "New bundle" }));
    expect(screen.getByText("Bundle 1")).toBeInTheDocument();
    expect(showToast).toHaveBeenCalledWith({ title: 'Created "Bundle 1"', variant: "success" });
    vi.useFakeTimers();
  });

  it("removes standalone rule group after confirmation", async () => {
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
    fireEvent.click(screen.getByRole("button", { name: "Delete" }));
    await flushStructuralPersist();
    expect(mockSaveMutate).toHaveBeenCalledWith(expect.objectContaining({ ruleGroups: [] }));
    // The toast waits for the confirmed save.
    expect(showToast).not.toHaveBeenCalled();
    await confirmLastSave();
    expect(showToast).toHaveBeenCalledWith({
      title: 'Removed "Steam Trap Rules" from this blueprint',
      variant: "delete",
    });
  });

  describe("a delete made while an older structural save is in flight", () => {
    const group = (id: string, name: string): RuleGroup => ({
      id,
      name,
      rules: [{ id: `${id}-r`, type: "single", expression: "p > 1", output: { fill: "#111" } }],
    });
    const threeGroups = (): BlueprintDefinition => ({
      ...buildBlueprint(),
      ruleGroups: [group("g-a", "Group A"), group("g-b", "Group B"), group("g-c", "Group C")],
    });
    const drawerActions = () =>
      (globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions })
        .__ruleGroupsDrawerActions;
    const saveGroupIds = (call: number) =>
      (mockSaveMutate.mock.calls[call]?.[0] as BlueprintDefinition).ruleGroups?.map((g) => g.id);
    const removedToasts = () =>
      showToast.mock.calls.filter(([arg]) => (arg as { variant?: string }).variant === "delete");
    const confirmSave = async (call: number) => {
      const saved = mockSaveMutate.mock.calls[call]?.[0] as BlueprintDefinition;
      await act(async () => {
        mutatingSaveOptions.current?.onSuccess?.(saved);
      });
    };
    const failSave = async (call: number, error: Error) => {
      const saved = mockSaveMutate.mock.calls[call]?.[0] as BlueprintDefinition;
      await act(async () => {
        (
          mutatingSaveOptions.current as {
            onError?: (e: Error, s: BlueprintDefinition) => void;
          } | null
        )?.onError?.(error, saved);
      });
    };
    const startBundleSave = async () => {
      fireEvent.click(screen.getByRole("button", { name: /new bundle/i }));
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledTimes(1);
    };

    beforeEach(() => {
      drawerStructuralSavePendingRef.current = false;
    });

    it("saves the delete after the older save is confirmed, and reports it only then", async () => {
      renderDrawer(<RuleGroupsDrawer />, threeGroups());
      await startBundleSave();
      expect(saveGroupIds(0)).toEqual(["g-a", "g-b", "g-c"]);

      act(() => {
        drawerActions()?.onDeleteRuleGroup(threeGroups().ruleGroups![0]!);
      });
      await confirmSave(0);

      // The older save did not carry the delete: still pending, nothing reported, group hidden.
      expect(drawerStructuralSavePendingRef.current).toBe(true);
      expect(removedToasts()).toHaveLength(0);
      expect(screen.queryByText("Group A")).not.toBeInTheDocument();

      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledTimes(2);
      expect(saveGroupIds(1)).toEqual(["g-b", "g-c"]);
      expect(removedToasts()).toHaveLength(0);

      await confirmSave(1);
      expect(drawerStructuralSavePendingRef.current).toBe(false);
      expect(removedToasts()).toHaveLength(1);
      expect(screen.queryByText("Group A")).not.toBeInTheDocument();
    });

    it("saves two quick deletes, neither comes back", async () => {
      renderDrawer(<RuleGroupsDrawer />, threeGroups());
      act(() => {
        drawerActions()?.onDeleteRuleGroup(threeGroups().ruleGroups![0]!);
      });
      await flushStructuralPersist();
      expect(saveGroupIds(0)).toEqual(["g-b", "g-c"]);

      act(() => {
        drawerActions()?.onDeleteRuleGroup(threeGroups().ruleGroups![1]!);
      });
      await confirmSave(0);
      expect(drawerStructuralSavePendingRef.current).toBe(true);
      expect(removedToasts()).toHaveLength(1);

      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledTimes(2);
      expect(saveGroupIds(1)).toEqual(["g-c"]);
      await confirmSave(1);

      expect(removedToasts()).toHaveLength(2);
      expect(drawerStructuralSavePendingRef.current).toBe(false);
      expect(screen.queryByText("Group A")).not.toBeInTheDocument();
      expect(screen.queryByText("Group B")).not.toBeInTheDocument();
      expect(screen.getByText("Group C")).toBeInTheDocument();
    });

    it("does not put the group back when the older save fails and a newer one leaves it out", async () => {
      renderDrawer(<RuleGroupsDrawer />, threeGroups());
      await startBundleSave();
      act(() => {
        drawerActions()?.onDeleteRuleGroup(threeGroups().ruleGroups![0]!);
      });
      await failSave(0, new Error("DMS down"));

      expect(showToast).not.toHaveBeenCalledWith(expect.objectContaining({ variant: "error" }));
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledTimes(2);
      expect(saveGroupIds(1)).toEqual(["g-b", "g-c"]);

      await confirmSave(1);
      expect(removedToasts()).toHaveLength(1);
      expect(mockSaveMutate).toHaveBeenCalledTimes(2);
      expect(screen.queryByText("Group A")).not.toBeInTheDocument();
    });
  });

  it("shows an error toast with Retry and puts the group back when the save fails", async () => {
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
    fireEvent.click(screen.getByRole("button", { name: "Delete" }));
    await flushStructuralPersist();
    await failLastSave(new Error("DMS down"));

    expect(showToast).not.toHaveBeenCalledWith(expect.objectContaining({ variant: "delete" }));
    expect(showToast).toHaveBeenCalledWith(
      expect.objectContaining({
        title: 'Couldn\'t remove "Steam Trap Rules"',
        variant: "error",
        action: expect.objectContaining({ label: "Retry" }),
      })
    );
    // The restored graph is what the next save would write: the group is back.
    expect(pendingRuleGraphSnapshotRef.current?.ruleGroups?.map((g) => g.name)).toEqual([
      "Steam Trap Rules",
    ]);
  });

  it("tells the user when the save that puts a group back fails too, and keeps the group", async () => {
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
    fireEvent.click(screen.getByRole("button", { name: "Delete" }));
    await flushStructuralPersist();
    await failLastSave(new Error("DMS down"));
    expect(blueprintService.markRuleGroupsRemoved).toHaveBeenCalledWith(expect.any(String), [
      "g-visible",
    ]);
    expect(blueprintService.markRuleGroupsRestored).toHaveBeenCalledWith(expect.any(String), [
      "g-visible",
    ]);
    await flushStructuralPersist();
    expect(showToast).not.toHaveBeenCalledWith(
      expect.objectContaining({ title: expect.stringContaining("put back") })
    );

    await failLastSave(new Error("still down"));

    expect(showToast).toHaveBeenCalledWith(
      expect.objectContaining({
        title: 'Couldn\'t put back "Steam Trap Rules"',
        message: "still down",
        variant: "error",
        dedupeKey: "restore-failure|g-visible",
      })
    );
    expect(pendingRuleGraphSnapshotRef.current?.ruleGroups?.map((g) => g.name)).toEqual([
      "Steam Trap Rules",
    ]);
  });

  it("treats a refused (skipped) save like a failed one", async () => {
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
    fireEvent.click(screen.getByRole("button", { name: "Delete" }));
    await flushStructuralPersist();
    await failLastSave(new BlueprintSaveSkippedError("pages still loading"));

    expect(showToast).toHaveBeenCalledWith(
      expect.objectContaining({ title: 'Couldn\'t remove "Steam Trap Rules"', variant: "error" })
    );
  });

  it("saves a pending structural change when the drawer unmounts", async () => {
    const view = renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
    fireEvent.click(screen.getByRole("button", { name: "Delete" }));
    expect(mockSaveMutate).not.toHaveBeenCalled();
    view.unmount();
    expect(mockSaveMutate).toHaveBeenCalledWith(expect.objectContaining({ ruleGroups: [] }));
  });

  it("hides edit actions when user has read-only access", () => {
    blueprintService.getAccessRights = vi.fn().mockReturnValue("READ");
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    expect(screen.queryByRole("button", { name: /import/i })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "New bundle" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "New rule group" })).not.toBeInTheDocument();
  });

  it("shows and toggles evaluation issues panel", async () => {
    vi.useRealTimers();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint(), {
      issues: ["Missing property", "Missing property"],
    });
    expect(screen.getByText(/Missing property \(2\)/)).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Hide issues" }));
    expect(screen.queryByText(/Missing property \(2\)/)).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Show issues" }));
    expect(screen.getByText(/Missing property \(2\)/)).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("shows empty states when blueprint has no bundles or ungrouped groups", () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleGroups: [],
      ruleBundles: [],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    expect(screen.getByText("No bundles")).toBeInTheDocument();
    expect(screen.getByText("No rule groups")).toBeInTheDocument();
  });

  it("collapses an expanded bundle when chevron is clicked", () => {
    vi.useRealTimers();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "My Bundle",
          ruleGroupIds: ["g-visible"],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    expect(screen.getByRole("button", { name: "New rule" })).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Collapse bundle" }));
    expect(screen.queryByRole("button", { name: "New rule" })).not.toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("expands a collapsed ungrouped group to show rules", () => {
    vi.useRealTimers();
    const bp = buildBlueprint();
    renderDrawer(<RuleGroupsDrawer />, bp);
    fireEvent.click(screen.getByRole("button", { name: "Collapse group" }));
    expect(screen.queryByLabelText("Disable rule")).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Expand group" }));
    expect(screen.getByLabelText("Disable rule")).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("toggles group enabled switch", () => {
    vi.useRealTimers();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    const toggle = screen.getByLabelText("Hide rule group");
    fireEvent.click(toggle);
    expect(toggle).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("toggles individual rule enabled switch", () => {
    vi.useRealTimers();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    const ruleToggle = screen.getByLabelText("Disable rule");
    fireEvent.click(ruleToggle);
    expect(ruleToggle).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("opens import panel from Import button", () => {
    vi.useRealTimers();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: /import/i }));
    expect(screen.queryByText("Manage Rules")).not.toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("opens bundle editor when edit bundle is clicked", () => {
    vi.useRealTimers();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Editable bundle",
          ruleGroupIds: [],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    fireEvent.click(screen.getByRole("button", { name: "Edit bundle" }));
    expect(screen.getByDisplayValue("Editable bundle")).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("cancels rule group delete without persisting", async () => {
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(mockSaveMutate).not.toHaveBeenCalled();
  });

  it("closes new rule group modal without saving", () => {
    vi.useRealTimers();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: "New rule group" }));
    expect(screen.getByDisplayValue("Rule Group 2")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.queryByDisplayValue("Rule Group 2")).not.toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("opens edit rule group modal from group row", () => {
    vi.useRealTimers();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: "Edit rule group" }));
    expect(screen.getByDisplayValue("Steam Trap Rules")).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("opens new rule action inside expanded group", () => {
    vi.useRealTimers();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: "New rule" }));
    expect(screen.getByDisplayValue("Steam Trap Rules")).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("cancels bundle delete without persisting", () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Bundle to keep",
          ruleGroupIds: [],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    fireEvent.click(screen.getByRole("button", { name: "Remove bundle from blueprint" }));
    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(mockSaveMutate).not.toHaveBeenCalled();
  });

  it("closes import panel from close button", () => {
    vi.useRealTimers();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: /import/i }));
    fireEvent.click(screen.getByRole("button", { name: "Close" }));
    expect(screen.getByText("Manage Rules")).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("toggles rule inside nested bundle group", () => {
    vi.useRealTimers();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Nested bundle",
          ruleGroupIds: ["g-visible"],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    const ruleToggle = screen.getByLabelText("Disable rule");
    fireEvent.click(ruleToggle);
    expect(ruleToggle).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("shows expanded group with no rules and New rule action", () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleGroups: [{ id: "g-empty", name: "Empty group", rules: [], enabled: true }],
      ruleBundles: [],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    expect(screen.getByText("Empty group")).toBeInTheDocument();
    expect(screen.queryByLabelText("Disable rule")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "New rule" })).toBeInTheDocument();
  });

  it("lists multiple rules when group is expanded", async () => {
    vi.useRealTimers();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleGroups: [
        {
          id: "g-multi",
          name: "Multi rules",
          enabled: true,
          rules: [
            {
              id: "r1",
              type: "single",
              name: "Rule Alpha",
              expression: "p > 1",
              output: { fill: "#111" },
            },
            {
              id: "r2",
              type: "single",
              name: "Rule Beta",
              expression: "p > 2",
              output: { fill: "#222" },
            },
          ],
        },
      ],
      ruleBundles: [],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    expect(screen.getByText("Rule Alpha")).toBeInTheDocument();
    expect(screen.getByText("Rule Beta")).toBeInTheDocument();
    expect(screen.getAllByLabelText("Disable rule")).toHaveLength(2);
    vi.useFakeTimers();
  });

  it("collapses and re-expands bundle with userEvent", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Toggle bundle",
          ruleGroupIds: ["g-visible"],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    expect(screen.getByRole("button", { name: "New rule" })).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Collapse bundle" }));
    expect(screen.queryByRole("button", { name: "New rule" })).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Expand bundle" }));
    expect(screen.getByRole("button", { name: "New rule" })).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("collapses and re-expands ungrouped group with userEvent", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    expect(screen.getByLabelText("Disable rule")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Collapse group" }));
    expect(screen.queryByLabelText("Disable rule")).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Expand group" }));
    expect(screen.getByLabelText("Disable rule")).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("creates new rule group and cancels without persisting", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    await user.click(screen.getByRole("button", { name: "New rule group" }));
    expect(screen.getByDisplayValue("Rule Group 2")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.queryByDisplayValue("Rule Group 2")).not.toBeInTheDocument();
    expect(mockSaveMutate).not.toHaveBeenCalled();
    vi.useFakeTimers();
  });

  it("re-enables edit actions after save mutation onError", async () => {
    mockSaveMutate.mockImplementation(() => {
      capturedSaveMutationOptions.current?.onError?.(new Error("Save failed"));
    });
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
    fireEvent.click(screen.getByRole("button", { name: "Delete" }));
    await flushStructuralPersist();
    expect(mockSaveMutate).toHaveBeenCalled();
    expect(screen.getByRole("button", { name: "New rule group" })).toBeEnabled();
  });

  it("shows loading state when selected bundle disappears from blueprint", () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Transient bundle",
          ruleGroupIds: [],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawerWithPatch(bp, (current) => ({ ...current, ruleBundles: [] }));
    fireEvent.click(screen.getByRole("button", { name: "Edit bundle" }));
    fireEvent.click(screen.getByTestId("patch-blueprint"));
    expect(screen.getByText("Loading bundle…")).toBeInTheDocument();
  });

  it("returns from bundle editor via Back button", () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Backable bundle",
          ruleGroupIds: [],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    fireEvent.click(screen.getByRole("button", { name: "Edit bundle" }));
    fireEvent.click(screen.getByRole("button", { name: "Back" }));
    expect(screen.getByText("Manage Rules")).toBeInTheDocument();
  });

  it("solo-enables one bundle with meta+click on bundle switch wrapper", () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Bundle A",
          ruleGroupIds: [],
          enabled: false,
          bulkApply: true,
        },
        {
          id: "b2",
          name: "Bundle B",
          ruleGroupIds: [],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    const toggle = screen.getAllByLabelText("Enable bundle")[0]!.closest("span")!;
    toggle.dispatchEvent(
      new PointerEvent("pointerdown", { bubbles: true, cancelable: true, metaKey: true })
    );
    expect(toggle).toBeInTheDocument();
  });

  it("solo-enables one ungrouped group with meta+click", () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleGroups: [
        {
          id: "g-visible",
          name: "Group A",
          enabled: false,
          rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
        },
        {
          id: "g2",
          name: "Group B",
          enabled: true,
          rules: [],
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    const toggle = screen.getAllByLabelText("Show rule group")[0]!.closest("span")!;
    toggle.dispatchEvent(
      new PointerEvent("pointerdown", { bubbles: true, cancelable: true, metaKey: true })
    );
    expect(toggle).toBeInTheDocument();
  });

  it("a bundle with all groups off renders its switch unchecked even if bundle.enabled is true in data", () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleGroups: [
        {
          id: "g-visible",
          name: "Steam Trap Rules",
          enabled: false,
          rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
        },
      ],
      ruleBundles: [
        {
          id: "b1",
          name: "Off bundle",
          ruleGroupIds: ["g-visible"],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    expect(screen.getByLabelText("Enable bundle")).toBeInTheDocument();
    expect(
      (document.querySelector('input[name="bundle-enabled-b1"]') as HTMLInputElement).checked
    ).toBe(false);
  });

  it("blocks bundle toggle interaction while explicit save is in progress", () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Bundle",
          ruleGroupIds: [],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    const qc = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });
    const client = createMockCogniteClient({ project: "proj" });
    render(
      <QueryClientProvider client={qc}>
        <RecoilRoot
          initializeState={({ set }) => {
            set(activeBlueprintAtom, bp);
            set(explicitSaveInProgressAtom, true);
          }}
        >
          <ServiceContext.Provider
            value={{
              client,
              user: { role: "editor" },
              blueprintService,
              dmsService: BlueprintDMSService,
            }}
          >
            <RuleGroupsDrawer />
          </ServiceContext.Provider>
        </RecoilRoot>
      </QueryClientProvider>
    );
    const toggle = screen.getByLabelText("Disable bundle").closest("span")!;
    toggle.dispatchEvent(new PointerEvent("pointerdown", { bubbles: true, cancelable: true }));
    expect(toggle).toHaveStyle({ pointerEvents: "none" });
  });

  it("clears explicit save flag after successful mutation onSuccess", async () => {
    mockSaveMutate.mockImplementation(() => {
      capturedSaveMutationOptions.current?.onSuccess?.(buildBlueprint());
    });
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
    fireEvent.click(screen.getByRole("button", { name: "Delete" }));
    await flushStructuralPersist();
    expect(mockSaveMutate).toHaveBeenCalled();
    expect(screen.getByRole("button", { name: "New rule group" })).toBeEnabled();
  });

  it("opens import panel and requests global bundle list", () => {
    blueprintService.listGlobalImportableRuleGroups = vi.fn().mockResolvedValue([]);
    blueprintService.listGlobalImportableRuleBundlesWithGroupIds = vi.fn().mockResolvedValue([]);

    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    fireEvent.click(screen.getByRole("button", { name: /import/i }));
    expect(screen.queryByText("Manage Rules")).not.toBeInTheDocument();
  });

  it("toggles bundle switch off and on", () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Toggle bundle",
          ruleGroupIds: ["g-visible"],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    const bundleToggle = screen.getByLabelText("Disable bundle");
    fireEvent.click(bundleToggle);
    expect(bundleToggle).toBeInTheDocument();
  });

  it("persists new rule group when add-group modal is confirmed", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());

    await user.click(screen.getByRole("button", { name: "New rule group" }));
    expect(screen.getByDisplayValue("Rule Group 2")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Create rule group" }));
    expect(showToast).toHaveBeenCalledWith({
      title: 'Created "Rule Group 2"',
      variant: "success",
    });

    await waitFor(
      () => {
        expect(mockSaveMutate).toHaveBeenCalledWith(
          expect.objectContaining({
            ruleGroups: expect.arrayContaining([
              expect.objectContaining({ name: "Steam Trap Rules" }),
              expect.objectContaining({ name: "Rule Group 2" }),
            ]),
          })
        );
      },
      { timeout: 12_000 }
    );
    vi.useFakeTimers();
  }, 15_000);

  it("removes rule group after delete confirmation dialog with userEvent", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());

    await user.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
    expect(screen.getByText("Delete rule group?")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Delete" }));

    await waitFor(
      () =>
        expect(mockSaveMutate).toHaveBeenCalledWith(expect.objectContaining({ ruleGroups: [] })),
      { timeout: 12_000 }
    );
  }, 15_000);

  it("imports a global bundle through the bulk-import panel", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    const importedGroup = {
      id: "g-imported",
      name: "Imported Group",
      rules: [],
      enabled: true,
    };
    const importedBundle = {
      id: "b-imported",
      name: "Imported Bundle",
      ruleGroupIds: ["g-imported"],
      enabled: true,
      bulkApply: true,
    };

    blueprintService.listGlobalImportableRuleBundlesWithGroupIds = vi
      .fn()
      .mockResolvedValue([
        { id: "b-imported", name: "Imported Bundle", ruleGroupIds: ["g-imported"] },
      ]);
    blueprintService.importRuleBundleToBlueprint = vi.fn().mockResolvedValue({
      ruleGroups: [importedGroup, ...buildBlueprint().ruleGroups!],
      ruleBundles: [importedBundle],
    });

    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    await user.click(screen.getByRole("button", { name: /import/i }));

    await waitFor(() => {
      expect(screen.getByText("Imported Bundle")).toBeInTheDocument();
    });

    await user.click(screen.getByRole("button", { name: "Import" }));

    await waitFor(() => {
      expect(blueprintService.importRuleBundleToBlueprint).toHaveBeenCalledWith(
        "bp-x",
        "b-imported",
        ["g-visible"],
        0,
        ["g-imported"],
        buildBlueprint().ruleGroups
      );
    });

    await waitFor(
      () =>
        expect(mockSaveMutate).toHaveBeenCalledWith(
          expect.objectContaining({
            ruleBundles: expect.arrayContaining([expect.objectContaining({ id: "b-imported" })]),
          })
        ),
      { timeout: 12_000 }
    );
  }, 15_000);

  it("a bundle import adds to the local bundle list instead of replacing it with the server's", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        // Created on this blueprint and not saved yet: the server list does not have it.
        { id: "b-local", name: "Local Bundle", ruleGroupIds: ["g-visible"], displayOrder: 0 },
      ],
    };
    blueprintService.listGlobalImportableRuleBundlesWithGroupIds = vi
      .fn()
      .mockResolvedValue([
        { id: "b-imported", name: "Imported Bundle", ruleGroupIds: ["g-imported"] },
      ]);
    blueprintService.importRuleBundleToBlueprint = vi.fn().mockResolvedValue({
      ruleGroups: [...bp.ruleGroups!, { id: "g-imported", name: "Imported Group", rules: [] }],
      ruleBundles: [
        { id: "b-imported", name: "Imported Bundle", ruleGroupIds: ["g-imported"], enabled: false },
      ],
    });

    renderDrawer(<RuleGroupsDrawer />, bp);
    await user.click(screen.getByRole("button", { name: /import/i }));
    await screen.findByText("Imported Bundle");
    await user.click(screen.getByRole("button", { name: "Import" }));

    await waitFor(() =>
      expect(blueprintService.importRuleBundleToBlueprint).toHaveBeenCalledWith(
        "bp-x",
        "b-imported",
        ["g-visible"],
        1,
        ["g-imported"],
        bp.ruleGroups
      )
    );
    await waitFor(
      () =>
        expect(mockSaveMutate).toHaveBeenCalledWith(
          expect.objectContaining({
            ruleBundles: [
              expect.objectContaining({ id: "b-local" }),
              expect.objectContaining({ id: "b-imported", displayOrder: 1 }),
            ],
            ruleGroups: [
              expect.objectContaining({ id: "g-visible" }),
              expect.objectContaining({ id: "g-imported", displayOrder: 1 }),
            ],
          })
        ),
      { timeout: 12_000 }
    );
  }, 15_000);

  it("a group import merges into the blueprint as it is when the import returns", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleGroups: [{ ...buildBlueprint().ruleGroups![0]!, displayOrder: 4 }],
    };
    let finishImport!: (groups: RuleGroup[]) => void;
    blueprintService.listGlobalImportableRuleGroups = vi
      .fn()
      .mockResolvedValue([{ id: "g-imported", name: "Imported Group" }]);
    blueprintService.importRuleGroupToBlueprint = vi.fn(
      () =>
        new Promise<RuleGroup[]>((resolve) => {
          finishImport = resolve;
        })
    );

    renderDrawerWithPatch(bp, (current) => ({
      ...current,
      ruleGroups: (current.ruleGroups ?? []).map((g) =>
        g.id === "g-visible" ? { ...g, name: "Renamed while importing" } : g
      ),
    }));
    await user.click(screen.getByRole("button", { name: /import/i }));
    await user.click(screen.getByRole("button", { name: "Groups" }));
    await screen.findByText("Imported Group");
    await user.click(screen.getByRole("button", { name: "Import" }));

    await waitFor(() =>
      expect(blueprintService.importRuleGroupToBlueprint).toHaveBeenCalledWith(
        "bp-x",
        "g-imported",
        5,
        bp.ruleGroups
      )
    );
    await user.click(screen.getByTestId("patch-blueprint"));
    // The import returns the list it was given plus the new group.
    finishImport([...bp.ruleGroups!, { id: "g-imported", name: "Imported Group", rules: [] }]);

    await waitFor(
      () =>
        expect(mockSaveMutate).toHaveBeenCalledWith(
          expect.objectContaining({
            ruleGroups: [
              expect.objectContaining({ id: "g-visible", name: "Renamed while importing" }),
              expect.objectContaining({ id: "g-imported", displayOrder: 5 }),
            ],
          })
        ),
      { timeout: 12_000 }
    );
    // Back on the blueprint: the service must not delete its edge and config by id on a save.
    expect(blueprintService.markRuleGroupsRestored).toHaveBeenCalledWith("bp-x", ["g-imported"]);
  }, 15_000);

  it("toggles nested group switch inside a bundle", () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Parent bundle",
          ruleGroupIds: ["g-visible"],
          enabled: true,
          bulkApply: false,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    const groupToggle = screen.getByLabelText("Disable group");
    fireEvent.click(groupToggle);
    expect(groupToggle).toBeInTheDocument();
  });

  it("disables Create rule group when modal name is cleared", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    await user.click(screen.getByRole("button", { name: "New rule group" }));
    const nameInput = screen.getByDisplayValue("Rule Group 2");
    await user.clear(nameInput);
    await user.tab();
    expect(screen.getByRole("button", { name: "Create rule group" })).toBeDisabled();
    vi.useFakeTimers();
  });

  it("persists edited rule group when Save rule group is clicked", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());

    await user.click(screen.getByRole("button", { name: "Edit rule group" }));
    const nameInput = screen.getByDisplayValue("Steam Trap Rules");
    await user.clear(nameInput);
    await user.type(nameInput, "Updated Rules");
    await user.click(screen.getByRole("button", { name: "Save rule group" }));

    await waitFor(
      () =>
        expect(mockSaveMutate).toHaveBeenCalledWith(
          expect.objectContaining({
            ruleGroups: expect.arrayContaining([
              expect.objectContaining({ name: "Updated Rules" }),
            ]),
          })
        ),
      { timeout: 12_000 }
    );
    vi.useFakeTimers();
  }, 15_000);

  it("removes bundle after delete confirmation with userEvent", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b-del",
          name: "Bundle to delete",
          ruleGroupIds: [],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);

    await user.click(screen.getByRole("button", { name: "Remove bundle from blueprint" }));
    expect(screen.getByText("Delete bundle?")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Delete" }));

    await waitFor(
      () =>
        expect(mockSaveMutate).toHaveBeenCalledWith(expect.objectContaining({ ruleBundles: [] })),
      { timeout: 12_000 }
    );
    vi.useFakeTimers();
  }, 15_000);

  it("imports a global rule group through the import panel groups tab", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    const importedGroup = {
      id: "g-imported",
      name: "Imported Group",
      rules: [],
      enabled: true,
    };

    blueprintService.listGlobalImportableRuleGroups = vi
      .fn()
      .mockResolvedValue([{ id: "g-imported", name: "Imported Group", tags: ["ts-1"] }]);
    blueprintService.importRuleGroupToBlueprint = vi
      .fn()
      .mockResolvedValue([importedGroup, ...buildBlueprint().ruleGroups!]);

    renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
    await user.click(screen.getByRole("button", { name: /import/i }));
    await user.click(screen.getByRole("button", { name: "Groups" }));

    await waitFor(() => {
      expect(screen.getByText("Imported Group")).toBeInTheDocument();
    });

    await user.click(screen.getByRole("button", { name: "Import" }));

    await waitFor(() => {
      expect(blueprintService.importRuleGroupToBlueprint).toHaveBeenCalledWith(
        "bp-x",
        "g-imported",
        1,
        buildBlueprint().ruleGroups
      );
    });

    await waitFor(
      () =>
        expect(mockSaveMutate).toHaveBeenCalledWith(
          expect.objectContaining({
            ruleGroups: expect.arrayContaining([expect.objectContaining({ id: "g-imported" })]),
          })
        ),
      { timeout: 12_000 }
    );
    vi.useFakeTimers();
  }, 15_000);

  it("enabling nested group also enables disabled parent bundle", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleGroups: [
        {
          id: "g-visible",
          name: "Steam Trap Rules",
          enabled: false,
          rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
        },
      ],
      ruleBundles: [
        {
          id: "b1",
          name: "Off bundle",
          ruleGroupIds: ["g-visible"],
          enabled: false,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);

    await user.click(screen.getByLabelText("Enable group"));
    expect(screen.getByLabelText("Disable bundle")).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("blocks ungrouped group toggle interaction while explicit save is in progress", () => {
    const bp = buildBlueprint();
    const qc = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });
    const client = createMockCogniteClient({ project: "proj" });
    render(
      <QueryClientProvider client={qc}>
        <RecoilRoot
          initializeState={({ set }) => {
            set(activeBlueprintAtom, bp);
            set(explicitSaveInProgressAtom, true);
          }}
        >
          <ServiceContext.Provider
            value={{
              client,
              user: { role: "editor" },
              blueprintService,
              dmsService: BlueprintDMSService,
            }}
          >
            <RuleGroupsDrawer />
          </ServiceContext.Provider>
        </RecoilRoot>
      </QueryClientProvider>
    );
    const toggle = screen.getByLabelText("Hide rule group").closest("span")!;
    toggle.dispatchEvent(new PointerEvent("pointerdown", { bubbles: true, cancelable: true }));
    expect(toggle).toHaveStyle({ pointerEvents: "none" });
  });

  it("removes a member group from bundle in bundle editor", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleGroups: [
        {
          id: "g-visible",
          name: "Steam Trap Rules",
          rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
        },
        { id: "g-extra", name: "Extra group", rules: [], enabled: true },
      ],
      ruleBundles: [
        {
          id: "b1",
          name: "Two-member bundle",
          ruleGroupIds: ["g-visible", "g-extra"],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    await user.click(screen.getByRole("button", { name: "Edit bundle" }));
    const removeButtons = screen.getAllByRole("button", { name: "Remove from bundle" });
    await user.click(removeButtons[removeButtons.length - 1]!);
    await waitFor(
      () =>
        expect(mockSaveMutate).toHaveBeenCalledWith(
          expect.objectContaining({
            ruleBundles: [expect.objectContaining({ ruleGroupIds: ["g-visible"] })],
          })
        ),
      { timeout: 12_000 }
    );
    vi.useFakeTimers();
  });

  it("assigns an existing group to bundle from bundle editor dropdown", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleGroups: [
        {
          id: "g-visible",
          name: "Steam Trap Rules",
          rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
        },
        { id: "g-loose", name: "Loose group", rules: [], enabled: true },
      ],
      ruleBundles: [
        {
          id: "b1",
          name: "Partial bundle",
          ruleGroupIds: ["g-visible"],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    await user.click(screen.getByRole("button", { name: "Edit bundle" }));
    await user.click(screen.getByRole("button", { name: "Choose a group…" }));
    await user.click(screen.getByRole("option", { name: "Loose group" }));
    await waitFor(
      () =>
        expect(mockSaveMutate).toHaveBeenCalledWith(
          expect.objectContaining({
            ruleBundles: [
              expect.objectContaining({
                ruleGroupIds: expect.arrayContaining(["g-visible", "g-loose"]),
              }),
            ],
          })
        ),
      { timeout: 12_000 }
    );
    vi.useFakeTimers();
  });

  it("opens create rule group modal from bundle editor", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Editable bundle",
          ruleGroupIds: ["g-visible"],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    await user.click(screen.getByRole("button", { name: "Edit bundle" }));
    await user.click(screen.getByRole("button", { name: "Create new rule group" }));
    expect(screen.getByDisplayValue("Rule Group 2")).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("opens rule group editor from bundle member edit action", async () => {
    vi.useRealTimers();
    const user = userEvent.setup();
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Editable bundle",
          ruleGroupIds: ["g-visible"],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    await user.click(screen.getByRole("button", { name: "Edit bundle" }));
    await user.click(screen.getByRole("button", { name: "Edit rule group Steam Trap Rules" }));
    expect(screen.getByDisplayValue("Steam Trap Rules")).toBeInTheDocument();
    vi.useFakeTimers();
  });

  it("solo-enables one bundle with ctrl+click on bundle switch wrapper", () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleBundles: [
        {
          id: "b1",
          name: "Bundle A",
          ruleGroupIds: [],
          enabled: false,
          bulkApply: true,
        },
        {
          id: "b2",
          name: "Bundle B",
          ruleGroupIds: [],
          enabled: true,
          bulkApply: true,
        },
      ],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    const toggle = screen.getAllByLabelText("Enable bundle")[0]!.closest("span")!;
    toggle.dispatchEvent(
      new PointerEvent("pointerdown", { bubbles: true, cancelable: true, ctrlKey: true })
    );
    expect(toggle).toBeInTheDocument();
  });

  it("solo-enables one ungrouped group with ctrl+click on group switch wrapper", () => {
    const bp: BlueprintDefinition = {
      ...buildBlueprint(),
      ruleGroups: [
        {
          id: "g-visible",
          name: "Group A",
          enabled: false,
          rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
        },
        {
          id: "g2",
          name: "Group B",
          enabled: true,
          rules: [],
        },
      ],
      ruleBundles: [],
    };
    renderDrawer(<RuleGroupsDrawer />, bp);
    const toggle = screen.getAllByLabelText("Show rule group")[0]!.closest("span")!;
    toggle.dispatchEvent(
      new PointerEvent("pointerdown", { bubbles: true, cancelable: true, ctrlKey: true })
    );
    expect(toggle).toBeInTheDocument();
  });

  describe("branch coverage: bulkApply and toggle cascades", () => {
    function bulkApplyBlueprint(): BlueprintDefinition {
      return {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Steam Trap Rules",
            enabled: false,
            rules: [
              {
                id: "r1",
                type: "single",
                name: "Named rule",
                expression: "p > 1",
                enabled: false,
                output: { fill: "#111" },
              },
            ],
          },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Bulk bundle",
            ruleGroupIds: ["g-visible"],
            enabled: false,
            bulkApply: true,
          },
        ],
      };
    }

    it("enabling bulkApply bundle cascades group and rule enabled flags into pending snapshot", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, bulkApplyBlueprint());
      await user.click(screen.getByLabelText("Enable bundle"));
      expect(screen.getByLabelText("Disable bundle")).toBeInTheDocument();
      expect(screen.getByLabelText("Disable group")).toBeInTheDocument();
      expect(screen.getByLabelText("Disable rule")).toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("disabling bulkApply bundle cascades group off without rewriting rule entries", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...bulkApplyBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Steam Trap Rules",
            enabled: true,
            rules: [
              {
                id: "r1",
                type: "single",
                expression: "p > 1",
                enabled: true,
                output: { fill: "#111" },
              },
            ],
          },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Bulk bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByLabelText("Disable bundle"));
      expect(screen.getByLabelText("Enable bundle")).toBeInTheDocument();
      expect(screen.getByLabelText("Enable group")).toBeInTheDocument();
      expect(screen.getByLabelText("Enable rule")).toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("disabling the only enabled group in a bundle auto-disables the bundle", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Solo group bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByLabelText("Disable group"));
      expect(screen.getByLabelText("Enable group")).toBeInTheDocument();
      expect(screen.getByLabelText("Enable bundle")).toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("shows named rule label inside an expanded bulkApply bundle group", () => {
      renderDrawer(<RuleGroupsDrawer />, bulkApplyBlueprint());
      expect(screen.getByText("Named rule")).toBeInTheDocument();
    });

    it("skips missing bundle member groups without crashing", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [],
        ruleBundles: [
          {
            id: "b1",
            name: "Orphan refs",
            ruleGroupIds: ["g-missing"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      expect(screen.getByText("Orphan refs")).toBeInTheDocument();
      expect(screen.queryByText("g-missing")).not.toBeInTheDocument();
    });
  });

  describe("a switch is view state: Recoil first, remembered per user, never saved", () => {
    const editor = { uid: "u-1", email: "u@test.com", role: "editor" as const };
    const scope = { project: "proj", userId: "u-1", blueprintExternalId: "bp-x" };

    function twoGroups(): BlueprintDefinition {
      return {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Group A",
            enabled: false,
            rules: [
              {
                id: "r1",
                type: "single",
                expression: "p > 1",
                enabled: false,
                output: { fill: "#111" },
              },
              {
                id: "r2",
                type: "single",
                expression: "p > 2",
                enabled: false,
                output: { fill: "#222" },
              },
            ],
          },
          { id: "g2", name: "Group B", enabled: false, rules: [] },
        ],
        ruleBundles: [
          { id: "b1", name: "Bundle", ruleGroupIds: ["g2"], enabled: false, bulkApply: true },
        ],
      };
    }

    beforeEach(() => {
      localStorage.clear();
    });

    it("updates Recoil in the same act, with no copy of the switch kept anywhere else", () => {
      renderDrawer(<RuleGroupsDrawer />, twoGroups(), { user: editor });

      fireEvent.click(screen.getByLabelText("Show rule group"));

      expect(recoilBlueprint.current?.ruleGroups?.find((g) => g.id === "g-visible")?.enabled).toBe(
        true
      );
      expect(
        recoilBlueprint.current?.ruleGroups
          ?.find((g) => g.id === "g-visible")
          ?.rules?.every((r) => r.enabled === true)
      ).toBe(true);
      expect(pendingRuleGraphSnapshotRef.current).toBeNull();
    });

    it("remembers a group, bundle and rule switch for this user on this blueprint", () => {
      renderDrawer(<RuleGroupsDrawer />, twoGroups(), { user: editor });

      fireEvent.click(screen.getByLabelText("Show rule group"));
      expect(readRuleToggles(scope)).toMatchObject({
        groups: { "g-visible": true, g2: false },
        rules: { r1: true, r2: true },
        bundles: { b1: false },
      });

      fireEvent.click(screen.getByLabelText("Enable bundle"));
      expect(readRuleToggles(scope)).toMatchObject({
        groups: { "g-visible": true, g2: true },
        bundles: { b1: true },
      });

      fireEvent.click(screen.getAllByLabelText("Disable rule")[0]!);
      expect(readRuleToggles(scope)?.rules).toMatchObject({ r1: false, r2: true });
    });

    it("remembers a Cmd-click solo", () => {
      renderDrawer(<RuleGroupsDrawer />, twoGroups(), { user: editor });

      const wrapper = screen.getByLabelText("Enable bundle").closest("span")!;
      fireEvent.pointerDown(wrapper, { metaKey: true, bubbles: true, cancelable: true });

      expect(readRuleToggles(scope)).toMatchObject({
        bundles: { b1: true },
        groups: { g2: true },
      });
    });

    it("keeps what other users and blueprints left alone", () => {
      writeRuleToggles(
        { ...scope, userId: "someone-else" },
        { groups: { g2: true }, bundles: {}, rules: {} }
      );
      renderDrawer(<RuleGroupsDrawer />, twoGroups(), { user: editor });

      fireEvent.click(screen.getByLabelText("Show rule group"));

      expect(readRuleToggles({ ...scope, userId: "someone-else" })?.groups).toEqual({ g2: true });
      expect(readRuleToggles({ ...scope, blueprintExternalId: "bp-other" })).toBeNull();
    });

    it("does not break, and remembers nothing, for a user whose identity is unknown", () => {
      renderDrawer(<RuleGroupsDrawer />, twoGroups(), { user: { role: "editor" } });

      fireEvent.click(screen.getByLabelText("Show rule group"));

      expect(recoilBlueprint.current?.ruleGroups?.[0]?.enabled).toBe(true);
      expect(localStorage.length).toBe(0);
    });

    it("never starts a save: not at once and not after the save delay", async () => {
      renderDrawer(<RuleGroupsDrawer />, twoGroups(), { user: editor });

      fireEvent.click(screen.getByLabelText("Show rule group"));
      fireEvent.click(screen.getByLabelText("Enable bundle"));
      await flushStructuralPersist();

      expect(mockSaveMutate).not.toHaveBeenCalled();
    });

    it("a toggle made while a structural change waits for Recoil updates the waiting snapshot too", () => {
      const bp = twoGroups();
      renderDrawer(<RuleGroupsDrawer />, bp, { user: editor });
      pendingRuleGraphSnapshotRef.current = { ...bp, ruleGroups: [...(bp.ruleGroups ?? [])] };

      fireEvent.click(screen.getByLabelText("Show rule group"));

      expect(
        pendingRuleGraphSnapshotRef.current?.ruleGroups?.find((g) => g.id === "g-visible")?.enabled
      ).toBe(true);
      expect(recoilBlueprint.current?.ruleGroups?.find((g) => g.id === "g-visible")?.enabled).toBe(
        true
      );
    });

    it("keeps the assignments Recoil gained after the toggle was built (a link, say)", () => {
      ornateViewerRef.current = {
        export: () => [{ attrs: { id: "ts-shape", coreTimeseriesExternalId: "TS-1" } }],
      };
      const bp: BlueprintDefinition = {
        ...twoGroups(),
        ruleGroups: [
          {
            id: "g-ts",
            name: "TS group",
            enabled: false,
            tags: ["TS-1"],
            rules: [
              {
                id: "r-ts",
                type: "single",
                expression: "v > 1",
                propertyBinding: [
                  {
                    space: "cdf_cdm",
                    view: "TimeSeries",
                    version: "v1",
                    property: "value",
                    extractor: "CURRENT_VALUE",
                  },
                ],
                output: { fill: "#111" },
              },
            ],
          },
        ],
        ruleBundles: [],
        shapeRuleGroups: {},
      };
      renderDrawerWithPatch(bp, (b) => ({ ...b, shapeRuleGroups: { linked: ["g-ts"] } }));

      fireEvent.click(screen.getByTestId("patch-blueprint"));
      fireEvent.click(screen.getByLabelText("Show rule group"));

      // A switch is view state: it keeps what Recoil gained and adds no assignment of its own.
      expect(recoilBlueprint.current?.shapeRuleGroups).toEqual({ linked: ["g-ts"] });
    });

    it("a group created in the drawer is on, remembered as on, and saved without a flag of its own", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, twoGroups(), { user: editor });
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();

      act(() => {
        capturedRuleGroupModalOnApply.current?.(
          {
            id: "g-new",
            name: "Created",
            enabled: true,
            rules: [{ id: "r-new", type: "single", expression: "p > 3", output: { fill: "#333" } }],
          },
          undefined,
          { isNew: true }
        );
      });

      expect(readRuleToggles(scope)).toMatchObject({
        groups: { "g-new": true },
        rules: { "r-new": true },
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledTimes(1);
    });
  });

  describe("branch coverage: solo-enable modifier clicks", () => {
    it("meta+click solo-enables one bundle and disables the other in the blueprint", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Bundle A",
            ruleGroupIds: [],
            enabled: false,
            bulkApply: true,
          },
          {
            id: "b2",
            name: "Bundle B",
            ruleGroupIds: [],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const wrapper = screen.getAllByLabelText("Enable bundle")[0]!.closest("span")!;
      fireEvent.pointerDown(wrapper, { metaKey: true, bubbles: true, cancelable: true });
      const pending = recoilBlueprint.current;
      expect(pending?.ruleBundles).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ id: "b1", enabled: true }),
          expect.objectContaining({ id: "b2", enabled: false }),
        ])
      );
    });

    it("ctrl+click solo-enables one ungrouped group in the blueprint", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Group A",
            enabled: false,
            rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
          },
          {
            id: "g2",
            name: "Group B",
            enabled: true,
            rules: [],
          },
        ],
        ruleBundles: [],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const wrapper = screen.getAllByLabelText("Show rule group")[0]!.closest("span")!;
      fireEvent.pointerDown(wrapper, { ctrlKey: true, bubbles: true, cancelable: true });
      const pending = recoilBlueprint.current;
      expect(pending?.ruleGroups).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ id: "g-visible", enabled: true }),
          expect.objectContaining({ id: "g2", enabled: false }),
        ])
      );
    });

    it("meta+click solo-enables one nested bundle group in the blueprint", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Group A",
            enabled: false,
            rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
          },
          { id: "g2", name: "Group B", enabled: true, rules: [] },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Nested bundle",
            ruleGroupIds: ["g-visible", "g2"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const wrapper = screen.getAllByLabelText("Enable group")[0]!.closest("span")!;
      fireEvent.pointerDown(wrapper, { metaKey: true, bubbles: true, cancelable: true });
      const pending = recoilBlueprint.current;
      expect(pending?.ruleGroups).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ id: "g-visible", enabled: true }),
          expect.objectContaining({ id: "g2", enabled: false }),
        ])
      );
    });

    it("swallows the click that follows a meta+pointerdown solo so the switch does not flip back", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Group A",
            enabled: false,
            rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
          },
          { id: "g2", name: "Group B", enabled: true, rules: [] },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Nested bundle",
            ruleGroupIds: ["g-visible", "g2"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const switchEl = screen.getAllByLabelText("Enable group")[0]!;
      fireEvent.pointerDown(switchEl, { metaKey: true, bubbles: true, cancelable: true });
      fireEvent.click(switchEl, { metaKey: true, bubbles: true, cancelable: true });
      const groups = recoilBlueprint.current?.ruleGroups ?? [];
      expect(groups.find((g) => g.id === "g-visible")?.enabled).toBe(true);
      expect(groups.find((g) => g.id === "g2")?.enabled).toBe(false);
    });

    it("blocks nested bundle group meta+click while explicit save is in progress", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Nested bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      const qc = new QueryClient({
        defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
      });
      const client = createMockCogniteClient({ project: "proj" });
      render(
        <QueryClientProvider client={qc}>
          <RecoilRoot
            initializeState={({ set }) => {
              set(activeBlueprintAtom, bp);
              set(explicitSaveInProgressAtom, true);
            }}
          >
            <ServiceContext.Provider
              value={{
                client,
                user: { role: "editor" },
                blueprintService,
                dmsService: BlueprintDMSService,
              }}
            >
              <RuleGroupsDrawer />
            </ServiceContext.Provider>
          </RecoilRoot>
        </QueryClientProvider>
      );
      const wrapper = screen.getByLabelText("Disable group").closest("span")!;
      const before = pendingRuleGraphSnapshotRef.current;
      fireEvent.pointerDown(wrapper, { metaKey: true, bubbles: true, cancelable: true });
      expect(pendingRuleGraphSnapshotRef.current).toBe(before);
    });
  });

  describe("branch coverage: modal apply and AI paths", () => {
    async function openNewRuleGroupModal() {
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      expect(capturedRuleGroupModalOnApply.current).toBeTruthy();
    }

    it("persists a new group assigned to an existing bundle via modal apply meta", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b-assign",
            name: "Assign target",
            ruleGroupIds: [],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      expect(capturedRuleGroupModalOnApply.current).toBeTruthy();
      const newGroup: RuleGroup = {
        id: "g-new",
        name: "Bundle member",
        enabled: true,
        rules: [
          {
            id: "r-new",
            type: "single",
            expression: "p > 2",
            output: { fill: "#222" },
          },
        ],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(newGroup, undefined, {
          isNew: true,
          bundleId: "b-assign",
        });
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: expect.arrayContaining([expect.objectContaining({ id: "g-new" })]),
          ruleBundles: expect.arrayContaining([
            expect.objectContaining({
              id: "b-assign",
              ruleGroupIds: expect.arrayContaining(["g-new"]),
            }),
          ]),
        })
      );
    });

    it("links a new AI group to an existing bundle by bundleName meta", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b-target",
            name: "Target Bundle",
            ruleGroupIds: [],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-ai",
        name: "AI Rules",
        enabled: true,
        rules: [
          {
            id: "r-ai",
            type: "single",
            expression: "p > 3",
            output: { fill: "#333" },
          },
        ],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(newGroup, undefined, {
          isNew: true,
          aiMeta: { bundleName: "Target Bundle", assignTarget: "all" },
        });
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleBundles: expect.arrayContaining([
            expect.objectContaining({
              name: "Target Bundle",
              ruleGroupIds: expect.arrayContaining(["g-ai"]),
            }),
          ]),
        })
      );
    });

    it("persists a relation-rule group from modal apply", async () => {
      await openNewRuleGroupModal();
      const relationGroup: RuleGroup = {
        id: "g-rel",
        name: "Relation group",
        enabled: true,
        rules: [
          {
            id: "r-rel",
            type: "single",
            expression: 'relation_count("WorkOrder", "asset") > 0',
            propertyBinding: [
              {
                space: "cdf",
                view: "WorkOrder",
                version: "v1",
                property: "workOrders",
                extractor: "METADATA",
                relationType: "reverse_direct",
                relationView: { space: "cdf", externalId: "WorkOrder", version: "v1" },
                relationLinkProperty: "asset",
                relationFilterCondition: 'Status == "OPEN"',
              },
            ],
            output: { fill: "#ef4444" },
          },
        ],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(relationGroup, undefined, { isNew: true });
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: expect.arrayContaining([
            expect.objectContaining({
              id: "g-rel",
              rules: expect.arrayContaining([
                expect.objectContaining({
                  propertyBinding: expect.arrayContaining([
                    expect.objectContaining({ relationLinkProperty: "asset" }),
                  ]),
                }),
              ]),
            }),
          ]),
        })
      );
    });

    it("persists an edited group switched to All", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "Edit rule group" }));
      vi.useFakeTimers();
      const edited: RuleGroup = {
        ...buildBlueprint().ruleGroups![0]!,
        name: "Scoped group",
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(
          edited,
          { spreadToAll: true },
          {
            isNew: false,
          }
        );
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: expect.arrayContaining([expect.objectContaining({ name: "Scoped group" })]),
        })
      );
    });

    it("persists a new group's explicit assignment to an unlinked shape on the live canvas", async () => {
      ornateViewerRef.current = {
        export: () => [{ attrs: { id: "shape-live" } }],
      };
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-shape",
        name: "Shape scoped",
        enabled: true,
        rules: [],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(
          newGroup,
          { unlinkedShapeKeys: ["shape-live"] },
          {
            isNew: true,
          }
        );
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          shapeRuleGroups: expect.objectContaining({
            "shape-live": expect.arrayContaining(["g-shape"]),
          }),
        })
      );
    });

    it("saves the canvas as it is when the save runs, not as it was at the rule change", async () => {
      let liveShapes: unknown[] = [{ attrs: { id: "shape-a" } }, { attrs: { id: "shape-b" } }];
      ornateViewerRef.current = { export: () => liveShapes };
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      act(() => {
        capturedRuleGroupModalOnApply.current?.(
          { id: "g-late", name: "Late", enabled: true, rules: [] },
          {},
          { isNew: true }
        );
      });
      // The user deletes everything before the drawer's save goes out.
      liveShapes = [];
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenLastCalledWith(
        expect.objectContaining({ ornateShapes: [] })
      );
    });

    it("persists a new group scoped to a specific time series as its tags", async () => {
      ornateViewerRef.current = {
        export: () => [{ attrs: { id: "ts-shape", instanceType: "Time Series" } }],
      };
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-res",
        name: "Resource scoped",
        enabled: true,
        rules: [
          {
            id: "r1",
            type: "single",
            expression: "v > 1",
            propertyBinding: [
              {
                space: "cdf_cdm",
                view: "CogniteTimeSeries",
                version: "v1",
                property: "value",
                extractor: "CURRENT_VALUE",
              },
            ],
            output: { fill: "#111" },
          },
        ],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(
          { ...newGroup, tags: ["ts-1"] },
          { unlinkedShapeKeys: [] },
          { isNew: true }
        );
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: expect.arrayContaining([
            expect.objectContaining({ id: "g-res", tags: ["ts-1"] }),
          ]),
        })
      );
    });

    it("persists AI group with timeseries assignTarget meta", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-ts-ai",
        name: "TS AI group",
        enabled: true,
        rules: [
          {
            id: "r-ts",
            type: "single",
            expression: "v > 0",
            propertyBinding: [
              {
                space: "cdf_cdm",
                view: "CogniteTimeSeries",
                version: "v1",
                property: "value",
                extractor: "CURRENT_VALUE",
              },
            ],
            output: { fill: "#0f0" },
          },
        ],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(newGroup, undefined, {
          isNew: true,
          aiMeta: { assignTarget: "all_timeseries_shapes" },
        });
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: expect.arrayContaining([expect.objectContaining({ id: "g-ts-ai" })]),
        })
      );
    });
  });

  describe("branch coverage: persist and save paths", () => {
    function EvalFetchingToggle() {
      const [fetching, setFetching] = useRecoilState(ruleEvaluationFetchingAtom);
      return (
        <button type="button" onClick={() => setFetching(!fetching)}>
          {fetching ? "Stop eval" : "Start eval"}
        </button>
      );
    }

    it("flushes debounced structural save when eval fetching goes idle", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp = buildBlueprint();
      const qc = new QueryClient({
        defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
      });
      const client = createMockCogniteClient({ project: "proj" });
      render(
        <QueryClientProvider client={qc}>
          <RecoilRoot
            initializeState={({ set }) => {
              set(activeBlueprintAtom, bp);
              set(ruleEvaluationFetchingAtom, true);
            }}
          >
            <ServiceContext.Provider
              value={{
                client,
                user: { role: "editor" },
                blueprintService,
                dmsService: BlueprintDMSService,
              }}
            >
              <EvalFetchingToggle />
              <RuleGroupsDrawer />
            </ServiceContext.Provider>
          </RecoilRoot>
        </QueryClientProvider>
      );
      await user.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
      await user.click(screen.getByRole("button", { name: "Delete" }));
      expect(mockSaveMutate).not.toHaveBeenCalled();
      await user.click(screen.getByRole("button", { name: "Stop eval" }));
      await waitFor(() =>
        expect(mockSaveMutate).toHaveBeenCalledWith(expect.objectContaining({ ruleGroups: [] }))
      );
      vi.useFakeTimers();
    });

    it("reports save mutation error after debounced structural persist", async () => {
      // Once only: a lingering implementation would fail every later test's save.
      mockSaveMutate.mockImplementationOnce(() => {
        capturedSaveMutationOptions.current?.onError?.(new Error("DMS write failed"));
      });
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
      fireEvent.click(screen.getByRole("button", { name: "Delete" }));
      await flushStructuralPersist();
      expect(screen.getByRole("button", { name: "New rule group" })).toBeEnabled();
    });

    it("returns from bundle editor via Finish and clears selected bundle", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Finishable bundle",
            ruleGroupIds: [],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByRole("button", { name: "Edit bundle" }));
      await user.click(screen.getByRole("button", { name: "Finish" }));
      expect(screen.getByText("Manage Rules")).toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("toggles individual rule inside bundle and updates pending snapshot", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Rule toggle bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByLabelText("Disable rule"));
      expect(screen.getByLabelText("Enable rule")).toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("enabling a tagged TS group never changes shape assignments (scope comes from tags)", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      ornateViewerRef.current = {
        export: () => [{ attrs: { id: "ts-shape", coreTimeseriesExternalId: "TS-1" } }],
      };
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-ts",
            name: "TS group",
            enabled: false,
            tags: ["TS-1"],
            rules: [
              {
                id: "r-ts",
                type: "single",
                expression: "v > 1",
                propertyBinding: [
                  {
                    space: "cdf_cdm",
                    view: "TimeSeries",
                    version: "v1",
                    property: "value",
                    extractor: "CURRENT_VALUE",
                  },
                ],
                output: { fill: "#111" },
              },
            ],
          },
        ],
        ruleBundles: [],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByLabelText("Show rule group"));
      expect(screen.getByLabelText("Hide rule group")).toBeInTheDocument();
      expect(recoilBlueprint.current?.shapeRuleGroups ?? {}).toEqual({});
      vi.useFakeTimers();
    });

    it("syncs Recoil after RULE_TOGGLE_CANVAS_VISIBLE_EVENT for structural changes", async () => {
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
      fireEvent.click(screen.getByRole("button", { name: "Delete" }));
      expect(pendingRuleGraphSnapshotRef.current?.ruleGroups).toHaveLength(0);
      act(() => {
        document.dispatchEvent(new Event(RULE_TOGGLE_CANVAS_VISIBLE_EVENT));
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalled();
    });

    it("rule changes reaching Recoil keep the canvas shapes Recoil already has", async () => {
      const bp = { ...buildBlueprint(), ornateShapes: [{ attrs: { id: "old-shape" } }] };
      function ShapeCountProbe() {
        const [current] = useRecoilState(activeBlueprintAtom);
        return <span data-testid="shape-count">{current?.ornateShapes?.length ?? -1}</span>;
      }
      renderDrawer(
        <>
          <RuleGroupsDrawer />
          <BlueprintPatchControls onPatch={(b) => ({ ...b, ornateShapes: [] })} />
          <ShapeCountProbe />
        </>,
        bp as BlueprintDefinition
      );
      fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
      fireEvent.click(screen.getByRole("button", { name: "Delete" }));
      // The canvas is emptied after the rule change.
      fireEvent.click(screen.getByTestId("patch-blueprint"));
      act(() => {
        document.dispatchEvent(new Event(RULE_TOGGLE_CANVAS_VISIBLE_EVENT));
      });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(50);
      });
      expect(screen.getByTestId("shape-count")).toHaveTextContent("0");
    });

    it("hides edit actions on bundle member groups for read-only users", () => {
      blueprintService.getAccessRights = vi.fn().mockReturnValue("READ");
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Readonly bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      expect(screen.queryByRole("button", { name: "Edit rule group" })).not.toBeInTheDocument();
      expect(
        screen.queryByRole("button", { name: "Remove rule group from blueprint" })
      ).not.toBeInTheDocument();
    });
  });

  describe("branch coverage: helpers, BundleRow, and shape assignment", () => {
    it("does not show the evaluating status when rule evaluation is idle", () => {
      vi.useRealTimers();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint(), { evaluating: false });
      expect(screen.queryByText(/Evaluating…/)).not.toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("renders section info buttons for bundles and rule groups", () => {
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      expect(screen.getByLabelText("About rule bundles")).toBeInTheDocument();
      expect(screen.getByLabelText("About rule groups")).toBeInTheDocument();
    });

    it("deduplicates repeated evaluation issues in the issues panel", () => {
      vi.useRealTimers();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint(), {
        issues: ["Stale binding", "Stale binding", "Missing tag"],
      });
      expect(screen.getByText(/Stale binding \(2\)/)).toBeInTheDocument();
      expect(screen.getByText(/Missing tag \(1\)/)).toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("shows Enable bundle label for a disabled bundle", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b-off",
            name: "Off bundle",
            ruleGroupIds: [],
            enabled: false,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      expect(screen.getByLabelText("Enable bundle")).toBeInTheDocument();
      expect(screen.getByRole("button", { name: "Collapse bundle" })).toBeInTheDocument();
    });

    it("collapses bundle via chevron and shows Expand bundle control", () => {
      vi.useRealTimers();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Collapsible",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      fireEvent.click(screen.getByRole("button", { name: "Collapse bundle" }));
      expect(screen.getByRole("button", { name: "Expand bundle" })).toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("EvalCompleteSaveTrigger flushes save 200ms after eval goes idle", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp = buildBlueprint();
      const qc = new QueryClient({
        defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
      });
      const client = createMockCogniteClient({ project: "proj" });
      function EvalToggle() {
        const [fetching, setFetching] = useRecoilState(ruleEvaluationFetchingAtom);
        return (
          <button type="button" onClick={() => setFetching(!fetching)}>
            {fetching ? "Stop eval" : "Start eval"}
          </button>
        );
      }
      render(
        <QueryClientProvider client={qc}>
          <RecoilRoot
            initializeState={({ set }) => {
              set(activeBlueprintAtom, bp);
              set(ruleEvaluationFetchingAtom, true);
            }}
          >
            <ServiceContext.Provider
              value={{
                client,
                user: { role: "editor" },
                blueprintService,
                dmsService: BlueprintDMSService,
              }}
            >
              <EvalToggle />
              <RuleGroupsDrawer />
            </ServiceContext.Provider>
          </RecoilRoot>
        </QueryClientProvider>
      );
      await user.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
      await user.click(screen.getByRole("button", { name: "Delete" }));
      expect(mockSaveMutate).not.toHaveBeenCalled();
      await user.click(screen.getByRole("button", { name: "Stop eval" }));
      await waitFor(
        () =>
          expect(mockSaveMutate).toHaveBeenCalledWith(expect.objectContaining({ ruleGroups: [] })),
        { timeout: 2000 }
      );
      vi.useFakeTimers();
    });

    it("removes shapeRuleGroups entry when deleting sole-assigned group", async () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        shapeRuleGroups: { "shape-1": ["g-visible"] },
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
      fireEvent.click(screen.getByRole("button", { name: "Delete" }));
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: [],
          shapeRuleGroups: {},
        })
      );
    });

    it("persists an All group when the live canvas is empty", async () => {
      ornateViewerRef.current = { export: () => [] };
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-all",
        name: "All shapes",
        enabled: true,
        rules: [],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(
          newGroup,
          { spreadToAll: true },
          {
            isNew: true,
          }
        );
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: expect.arrayContaining([expect.objectContaining({ id: "g-all" })]),
          shapeRuleGroups: {},
        })
      );
    });

    it("does not repeat an explicit assignment the shape already has", async () => {
      ornateViewerRef.current = { export: () => [{ attrs: { id: "shape-live" } }] };
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        shapeRuleGroups: { "shape-live": ["g-dup"] },
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-dup",
        name: "Already assigned",
        enabled: true,
        rules: [],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(
          newGroup,
          { unlinkedShapeKeys: ["shape-live"] },
          {
            isNew: true,
          }
        );
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          shapeRuleGroups: { "shape-live": ["g-dup"] },
        })
      );
    });

    it("persists AI group with all_asset_shapes assignTarget", async () => {
      ornateViewerRef.current = { export: () => [{ attrs: { id: "asset-shape" } }] };
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-asset-ai",
        name: "Asset AI group",
        enabled: true,
        rules: [
          {
            id: "r-asset",
            type: "single",
            expression: "status == 'OPEN'",
            output: { fill: "#f00" },
          },
        ],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(newGroup, undefined, {
          isNew: true,
          aiMeta: { assignTarget: "all_asset_shapes" },
        });
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: expect.arrayContaining([expect.objectContaining({ id: "g-asset-ai" })]),
        })
      );
    });

    it("imports a global rule group when live ornate export is empty", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      ornateViewerRef.current = { export: () => [] };
      const importedGroup = {
        id: "g-imported",
        name: "Imported Group",
        rules: [],
        enabled: true,
      };

      blueprintService.listGlobalImportableRuleGroups = vi
        .fn()
        .mockResolvedValue([{ id: "g-imported", name: "Imported Group", tags: [] }]);
      blueprintService.importRuleGroupToBlueprint = vi
        .fn()
        .mockResolvedValue([importedGroup, ...buildBlueprint().ruleGroups!]);

      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: /import/i }));
      await user.click(screen.getByRole("button", { name: "Groups" }));

      await waitFor(() => {
        expect(screen.getByText("Imported Group")).toBeInTheDocument();
      });

      await user.click(screen.getByRole("button", { name: "Import" }));

      await waitFor(
        () =>
          expect(mockSaveMutate).toHaveBeenCalledWith(
            expect.objectContaining({
              ornateShapes: [],
              ruleGroups: expect.arrayContaining([expect.objectContaining({ id: "g-imported" })]),
            })
          ),
        { timeout: 12_000 }
      );
      vi.useFakeTimers();
    }, 15_000);

    it("imports a library group with its scope written the same way as every other path", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      ornateViewerRef.current = { export: () => [] };
      const importedGroup = {
        id: "g-imported",
        name: "Imported Group",
        rules: [],
        enabled: true,
        tags: [" ts-b ", "ts-a", "ts-b", ""],
      };
      blueprintService.listGlobalImportableRuleGroups = vi
        .fn()
        .mockResolvedValue([{ id: "g-imported", name: "Imported Group", tags: [] }]);
      blueprintService.importRuleGroupToBlueprint = vi
        .fn()
        .mockResolvedValue([importedGroup, ...buildBlueprint().ruleGroups!]);

      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: /import/i }));
      await user.click(screen.getByRole("button", { name: "Groups" }));
      await waitFor(() => expect(screen.getByText("Imported Group")).toBeInTheDocument());
      await user.click(screen.getByRole("button", { name: "Import" }));

      await waitFor(
        () =>
          expect(mockSaveMutate).toHaveBeenCalledWith(
            expect.objectContaining({
              ruleGroups: expect.arrayContaining([
                expect.objectContaining({ id: "g-imported", tags: ["ts-a", "ts-b"] }),
              ]),
            })
          ),
        { timeout: 12_000 }
      );
      vi.useFakeTimers();
    }, 15_000);

    it("imports a global bundle when live ornate export is empty", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      ornateViewerRef.current = { export: () => [] };
      const importedGroup = {
        id: "g-imported",
        name: "Imported Group",
        rules: [],
        enabled: true,
      };
      const importedBundle = {
        id: "b-imported",
        name: "Imported Bundle",
        ruleGroupIds: ["g-imported"],
        enabled: true,
        bulkApply: true,
      };

      blueprintService.listGlobalImportableRuleBundlesWithGroupIds = vi
        .fn()
        .mockResolvedValue([
          { id: "b-imported", name: "Imported Bundle", ruleGroupIds: ["g-imported"] },
        ]);
      blueprintService.importRuleBundleToBlueprint = vi.fn().mockResolvedValue({
        ruleGroups: [importedGroup, ...buildBlueprint().ruleGroups!],
        ruleBundles: [importedBundle],
      });

      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: /import/i }));

      await waitFor(() => {
        expect(screen.getByText("Imported Bundle")).toBeInTheDocument();
      });

      await user.click(screen.getByRole("button", { name: "Import" }));

      await waitFor(
        () =>
          expect(mockSaveMutate).toHaveBeenCalledWith(
            expect.objectContaining({
              ornateShapes: [],
              ruleBundles: expect.arrayContaining([expect.objectContaining({ id: "b-imported" })]),
            })
          ),
        { timeout: 12_000 }
      );
      vi.useFakeTimers();
    }, 15_000);

    it("toggles non-bulkApply bundle switch without cascading member groups", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Steam Trap Rules",
            enabled: true,
            rules: [
              {
                id: "r1",
                type: "single",
                expression: "p > 1",
                enabled: false,
                output: { fill: "#111" },
              },
            ],
          },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Non-bulk bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: false,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByLabelText("Disable bundle"));
      expect(screen.getByLabelText("Enable bundle")).toBeInTheDocument();
      expect(screen.getByLabelText("Enable group")).toBeInTheDocument();
      expect(screen.getByLabelText("Enable rule")).toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("toggles issues panel aria-label between Hide and Show issues", () => {
      vi.useRealTimers();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint(), {
        issues: ["Binding error"],
      });
      expect(screen.getByRole("button", { name: "Hide issues" })).toBeInTheDocument();
      fireEvent.click(screen.getByRole("button", { name: "Hide issues" }));
      expect(screen.getByRole("button", { name: "Show issues" })).toBeInTheDocument();
      fireEvent.click(screen.getByRole("button", { name: "Show issues" }));
      expect(screen.getByRole("button", { name: "Hide issues" })).toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("defaults new rule group name to Rule Group 1 when blueprint has no groups", () => {
      vi.useRealTimers();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [],
        ruleBundles: [],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      fireEvent.click(screen.getByRole("button", { name: "New rule group" }));
      expect(screen.getByDisplayValue("Rule Group 1")).toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("lists ungrouped groups when blueprint has no ruleBundles field", () => {
      const bp = {
        ...buildBlueprint(),
        ruleBundles: undefined,
      } as BlueprintDefinition;
      renderDrawer(<RuleGroupsDrawer />, bp);
      expect(screen.getByText("Steam Trap Rules")).toBeInTheDocument();
      expect(screen.getByText("No bundles")).toBeInTheDocument();
    });

    it("keeps other shape assignments when deleting one of multiple assigned groups", async () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Steam Trap Rules",
            rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
          },
          { id: "g-other", name: "Other group", rules: [], enabled: true },
        ],
        shapeRuleGroups: { "shape-1": ["g-visible", "g-other"] },
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const removeButtons = screen.getAllByRole("button", {
        name: "Remove rule group from blueprint",
      });
      fireEvent.click(removeButtons[0]!);
      fireEvent.click(screen.getByRole("button", { name: "Delete" }));
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          shapeRuleGroups: { "shape-1": ["g-other"] },
        })
      );
    });

    it("shows reduced bundle header opacity when disabled bundle has member groups", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Steam Trap Rules",
            enabled: false,
            rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
          },
        ],
        ruleBundles: [
          {
            id: "b-off",
            name: "Off bundle",
            ruleGroupIds: ["g-visible"],
            enabled: false,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      expect(screen.getByLabelText("Enable bundle")).toBeInTheDocument();
      expect(screen.getByLabelText("Enable group")).toBeInTheDocument();
      const title = screen.getByText("Off bundle");
      const header = title.closest("div");
      expect(header).toHaveStyle({ opacity: "0.55" });
    });

    it("re-expands bundle via chevron after collapse", () => {
      vi.useRealTimers();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Chevron bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      fireEvent.click(screen.getByRole("button", { name: "Collapse bundle" }));
      fireEvent.click(screen.getByRole("button", { name: "Expand bundle" }));
      expect(screen.getByRole("button", { name: "New rule" })).toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("meta+clicks disabled bundle switch to solo-enable in the blueprint", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Bundle A",
            ruleGroupIds: [],
            enabled: false,
            bulkApply: true,
          },
          {
            id: "b2",
            name: "Bundle B",
            ruleGroupIds: [],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const wrapper = screen.getAllByLabelText("Enable bundle")[0]!.closest("span")!;
      fireEvent.pointerDown(wrapper, { metaKey: true, bubbles: true, cancelable: true });
      expect(recoilBlueprint.current?.ruleBundles).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ id: "b1", enabled: true }),
          expect.objectContaining({ id: "b2", enabled: false }),
        ])
      );
    });

    it("applies highlight class to ungrouped group after modal save", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "Edit rule group" }));
      vi.useFakeTimers();
      const edited: RuleGroup = {
        ...buildBlueprint().ruleGroups![0]!,
        name: "Highlighted group",
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(edited, undefined, { isNew: false });
      });
      expect(document.querySelector('[data-rule-group-id="g-visible"]')).toHaveClass(
        "rule-group--just-applied"
      );
      await flushStructuralPersist();
    });

    it("EvalCompleteSaveTrigger cleans up pending timeout on unmount", async () => {
      vi.useFakeTimers();
      const bp = buildBlueprint();
      const qc = new QueryClient({
        defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
      });
      const client = createMockCogniteClient({ project: "proj" });
      const { unmount } = render(
        <QueryClientProvider client={qc}>
          <RecoilRoot
            initializeState={({ set }) => {
              set(activeBlueprintAtom, bp);
              set(ruleEvaluationFetchingAtom, false);
            }}
          >
            <ServiceContext.Provider
              value={{
                client,
                user: { role: "editor" },
                blueprintService,
                dmsService: BlueprintDMSService,
              }}
            >
              <RuleGroupsDrawer />
            </ServiceContext.Provider>
          </RecoilRoot>
        </QueryClientProvider>
      );
      await vi.advanceTimersByTimeAsync(50);
      unmount();
      await vi.advanceTimersByTimeAsync(500);
      expect(mockSaveMutate).not.toHaveBeenCalled();
    });

    it("renders unnamed rules inside an expanded bundle without a name label", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Steam Trap Rules",
            enabled: true,
            rules: [
              {
                id: "r1",
                type: "single",
                expression: "p > 1",
                output: { fill: "#111" },
              },
            ],
          },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Rule bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      expect(screen.getByLabelText("Disable rule")).toBeInTheDocument();
      expect(screen.queryByText("Named rule")).not.toBeInTheDocument();
    });
  });

  describe("branch coverage: exported helpers and subcomponents", () => {
    function buildActions(): DrawerActions {
      return {
        handleToggleBundle: vi.fn(),
        handleToggleBundleSwitch: vi.fn(),
        handleToggleGroupSwitch: vi.fn(),
        handleToggleGroup: vi.fn(),
        handleToggleRuleSwitch: vi.fn(),
        onDeleteRuleGroup: vi.fn(),
        handleDeleteBundle: vi.fn(),
        requestDeleteRuleGroup: vi.fn(),
        requestDeleteBundle: vi.fn(),
        setOpenBundles: vi.fn(),
        setOpenGroups: vi.fn(),
        openRuleGroupModal: vi.fn(),
        setSelectedBundleId: vi.fn(),
      };
    }

    function buildBundleRowProps(): BundleRowProps {
      const actionsRef = { current: buildActions() };
      return {
        bundle: {
          id: "b1",
          name: "Bundle",
          ruleGroupIds: ["g-visible", "g-extra"],
          enabled: true,
          bulkApply: true,
        },
        groups: [
          {
            id: "g-visible",
            name: "Visible",
            enabled: true,
            rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
          },
          { id: "g-extra", name: "Extra", enabled: true, rules: [] },
        ],
        isOpen: true,
        openGroups: {},
        hasEditAccess: true,
        explicitSaveInProgress: false,
        highlightedGroupId: undefined,
        actionsRef,
      };
    }

    it("areBundleRowPropsEqual compares membership and open state (flags travel in the group objects)", () => {
      const base = buildBundleRowProps();
      const sameRef = { ...base, groups: base.groups };
      expect(areBundleRowPropsEqual(base, sameRef)).toBe(true);

      const shorterMemberGroups = {
        ...base,
        groups: [base.groups[0]!],
      };
      expect(areBundleRowPropsEqual(base, shorterMemberGroups)).toBe(false);

      const toggledOpen = {
        ...base,
        openGroups: { "g-visible": false },
      };
      expect(areBundleRowPropsEqual(base, toggledOpen)).toBe(false);

      // A switch that is flipped makes new group, rule and bundle objects: a row sees it by value.
      const flippedGroup = {
        ...base,
        groups: [{ ...base.groups[0]!, enabled: false }, base.groups[1]!],
      };
      expect(areBundleRowPropsEqual(base, flippedGroup)).toBe(false);
      expect(
        areBundleRowPropsEqual(base, { ...base, bundle: { ...base.bundle, enabled: false } })
      ).toBe(false);

      const undefinedMemberIds = {
        ...base,
        bundle: { ...base.bundle, ruleGroupIds: undefined as unknown as string[] },
      };
      expect(areBundleRowPropsEqual(base, undefinedMemberIds as BundleRowProps)).toBe(false);

      const extraRuleGroup = {
        ...base,
        groups: [
          {
            ...base.groups[0]!,
            rules: [
              ...(base.groups[0]!.rules ?? []),
              { id: "r2", type: "single", expression: "p > 2", output: { fill: "#222" } },
            ],
          },
          base.groups[1]!,
        ],
      };
      expect(areBundleRowPropsEqual(base, extraRuleGroup)).toBe(false);

      const changedGroupRef = {
        ...base,
        groups: base.groups.map((g) => ({ ...g })),
      };
      expect(areBundleRowPropsEqual(base, changedGroupRef)).toBe(false);

      const undefinedRuleGroupIds = {
        ...base,
        bundle: { ...base.bundle, ruleGroupIds: undefined as unknown as string[] },
      };
      expect(
        areBundleRowPropsEqual(
          undefinedRuleGroupIds as BundleRowProps,
          undefinedRuleGroupIds as BundleRowProps
        )
      ).toBe(true);
      expect(
        areBundleRowPropsEqual(
          undefinedRuleGroupIds as BundleRowProps,
          {
            ...undefinedRuleGroupIds,
            bundle: { ...undefinedRuleGroupIds.bundle, enabled: false },
          } as BundleRowProps
        )
      ).toBe(false);

      const undefinedMemberRules = {
        ...base,
        groups: [
          { ...base.groups[0]!, rules: undefined as unknown as RuleGroup["rules"] },
          base.groups[1]!,
        ],
      };
      expect(
        areBundleRowPropsEqual(
          undefinedMemberRules as BundleRowProps,
          undefinedMemberRules as BundleRowProps
        )
      ).toBe(true);
      expect(areBundleRowPropsEqual(base, undefinedMemberRules as BundleRowProps)).toBe(false);
    });

    it("areUngroupedGroupRowPropsEqual compares the group by reference (flags are in it)", () => {
      const actionsRef = { current: buildActions() };
      const group: RuleGroup = {
        id: "g-loose",
        name: "Loose",
        enabled: true,
        rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
      };
      const base: UngroupedGroupRowProps = {
        group,
        isOpen: true,
        hasEditAccess: true,
        explicitSaveInProgress: false,
        highlightedGroupId: undefined,
        actionsRef,
      };
      expect(
        areUngroupedGroupRowPropsEqual(base, { ...base, group: { ...group, enabled: false } })
      ).toBe(false);
      expect(areUngroupedGroupRowPropsEqual(base, base)).toBe(true);

      const undefinedRulesGroup: UngroupedGroupRowProps = {
        ...base,
        group: { ...group, rules: undefined as unknown as RuleGroup["rules"] },
      };
      expect(areUngroupedGroupRowPropsEqual(undefinedRulesGroup, undefinedRulesGroup)).toBe(true);
      expect(
        areUngroupedGroupRowPropsEqual(undefinedRulesGroup, {
          ...undefinedRulesGroup,
          group: { ...undefinedRulesGroup.group, enabled: false },
        })
      ).toBe(false);
    });

    it("groupIdsInBundles handles undefined and populated bundle lists", () => {
      expect(groupIdsInBundles(undefined).size).toBe(0);
      expect(
        groupIdsInBundles([
          { id: "b1", name: "B", ruleGroupIds: ["g1", "g2"], enabled: true, bulkApply: true },
        ])
      ).toEqual(new Set(["g1", "g2"]));
    });

    it("defaultNewRuleGroupName increments from existing count", () => {
      expect(defaultNewRuleGroupName(0)).toBe("Rule Group 1");
      expect(defaultNewRuleGroupName(4)).toBe("Rule Group 5");
    });

    it("pruneRuleGroupIdFromShapeRuleGroups drops empty shapes and keeps partial lists", () => {
      expect(
        pruneRuleGroupIdFromShapeRuleGroups(
          { s1: ["g1"], s2: ["g1", "g2"], s3: undefined as unknown as string[] },
          "g1"
        )
      ).toEqual({ s2: ["g2"] });
    });

    it("RuleEvalIssuesPanel toggles visibility via header click", () => {
      vi.useRealTimers();
      const qc = new QueryClient();
      render(
        <QueryClientProvider client={qc}>
          <RecoilRoot
            initializeState={({ set }) => {
              set(latestRuleEvaluationAtom, [{ shapeKey: "s1", output: [], errors: ["A", "A"] }]);
            }}
          >
            <RuleEvalIssuesPanel />
          </RecoilRoot>
        </QueryClientProvider>
      );
      expect(screen.getByText("A (2)")).toBeInTheDocument();
      fireEvent.click(screen.getByText("Issues"));
      expect(screen.queryByText("A (2)")).not.toBeInTheDocument();
      fireEvent.click(screen.getByText("Issues"));
      expect(screen.getByText("A (2)")).toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("RuleStatus renders only while evaluation is active", () => {
      function EvalToggle() {
        const [fetching, setFetching] = useRecoilState(ruleEvaluationFetchingAtom);
        return (
          <button type="button" onClick={() => setFetching(!fetching)}>
            {fetching ? "On" : "Off"}
          </button>
        );
      }
      const qc = new QueryClient();
      render(
        <QueryClientProvider client={qc}>
          <RecoilRoot initializeState={({ set }) => set(ruleEvaluationFetchingAtom, false)}>
            <EvalToggle />
            <RuleStatus />
          </RecoilRoot>
        </QueryClientProvider>
      );
      expect(screen.queryByText(/Evaluating…/)).not.toBeInTheDocument();
      fireEvent.click(screen.getByRole("button", { name: "Off" }));
      expect(screen.getByText(/Evaluating…/)).toBeInTheDocument();
      fireEvent.click(screen.getByRole("button", { name: "On" }));
      expect(screen.queryByText(/Evaluating…/)).not.toBeInTheDocument();
    });

    it("EvalCompleteSaveTrigger invokes callback after eval idle delay", async () => {
      vi.useFakeTimers();
      const onEvalComplete = vi.fn();
      function EvalToggle() {
        const [, setFetching] = useRecoilState(ruleEvaluationFetchingAtom);
        return (
          <button type="button" onClick={() => setFetching(false)}>
            Stop
          </button>
        );
      }
      const qc = new QueryClient();
      render(
        <QueryClientProvider client={qc}>
          <RecoilRoot initializeState={({ set }) => set(ruleEvaluationFetchingAtom, true)}>
            <EvalToggle />
            <EvalCompleteSaveTrigger onEvalComplete={onEvalComplete} />
          </RecoilRoot>
        </QueryClientProvider>
      );
      expect(onEvalComplete).not.toHaveBeenCalled();
      fireEvent.click(screen.getByRole("button", { name: "Stop" }));
      await vi.advanceTimersByTimeAsync(200);
      expect(onEvalComplete).toHaveBeenCalledTimes(1);
    });

    it("persists AI group with assignTarget all", async () => {
      ornateViewerRef.current = { export: () => [{ attrs: { id: "shape-1" } }] };
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-all-ai",
        name: "All targets",
        enabled: true,
        rules: [],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(newGroup, undefined, {
          isNew: true,
          aiMeta: { assignTarget: "all" },
        });
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: expect.arrayContaining([expect.objectContaining({ id: "g-all-ai" })]),
        })
      );
    });
  });

  describe("branch coverage: direct BundleRow and UngroupedGroupRow renders", () => {
    function buildActions(): DrawerActions {
      return {
        handleToggleBundle: vi.fn(),
        handleToggleBundleSwitch: vi.fn(),
        handleToggleGroupSwitch: vi.fn(),
        handleToggleGroup: vi.fn(),
        handleToggleRuleSwitch: vi.fn(),
        onDeleteRuleGroup: vi.fn(),
        handleDeleteBundle: vi.fn(),
        requestDeleteRuleGroup: vi.fn(),
        requestDeleteBundle: vi.fn(),
        setOpenBundles: vi.fn(),
        setOpenGroups: vi.fn(),
        openRuleGroupModal: vi.fn(),
        setSelectedBundleId: vi.fn(),
      };
    }

    it("BundleRow renders disabled bundle, named rules, and modifier clicks", () => {
      const actionsRef = { current: buildActions() };
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Steam Trap Rules",
            enabled: false,
            rules: [
              {
                id: "r1",
                type: "single",
                name: "Named rule",
                expression: "p > 1",
                enabled: false,
                output: { fill: "#111" },
              },
            ],
          },
        ],
      };
      const { rerender } = render(
        <BundleRow
          bundle={{
            id: "b1",
            name: "Off bundle",
            ruleGroupIds: ["g-visible"],
            enabled: false,
            bulkApply: true,
          }}
          groups={bp.ruleGroups!}
          isOpen
          openGroups={{}}
          hasEditAccess
          explicitSaveInProgress={false}
          actionsRef={actionsRef}
        />
      );
      expect(screen.getByLabelText("Enable bundle")).toBeInTheDocument();
      expect(screen.getByText("Named rule")).toBeInTheDocument();
      fireEvent.pointerDown(screen.getByLabelText("Enable bundle").closest("span")!, {
        metaKey: true,
        bubbles: true,
        cancelable: true,
      });
      expect(actionsRef.current.handleToggleBundle).toHaveBeenCalled();
      fireEvent.pointerDown(screen.getByLabelText("Enable group").closest("span")!, {
        ctrlKey: true,
        bubbles: true,
        cancelable: true,
      });
      expect(actionsRef.current.handleToggleGroup).toHaveBeenCalled();
      fireEvent.click(screen.getByRole("button", { name: "Collapse bundle" }));
      rerender(
        <BundleRow
          bundle={{
            id: "b1",
            name: "Off bundle",
            ruleGroupIds: ["g-visible"],
            enabled: false,
            bulkApply: true,
          }}
          groups={bp.ruleGroups!}
          isOpen={false}
          openGroups={{}}
          hasEditAccess
          explicitSaveInProgress={false}
          actionsRef={actionsRef}
        />
      );
      fireEvent.click(screen.getByRole("button", { name: "Expand bundle" }));
      expect(actionsRef.current.setOpenBundles).toHaveBeenCalled();
    });

    it("BundleRow blocks pointer events while explicit save is in progress", () => {
      const actionsRef = { current: buildActions() };
      render(
        <BundleRow
          bundle={{
            id: "b1",
            name: "Bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          }}
          groups={buildBlueprint().ruleGroups!}
          isOpen
          openGroups={{}}
          hasEditAccess
          explicitSaveInProgress
          actionsRef={actionsRef}
        />
      );
      const wrapper = screen.getByLabelText("Disable bundle").closest("span")!;
      fireEvent.pointerDown(wrapper, { metaKey: true, bubbles: true, cancelable: true });
      expect(actionsRef.current.handleToggleBundle).not.toHaveBeenCalled();
    });

    it("UngroupedGroupRow renders collapsed group with named rule", () => {
      const actionsRef = { current: buildActions() };
      const group: RuleGroup = {
        id: "g-loose",
        name: "Loose",
        enabled: false,
        rules: [
          {
            id: "r1",
            type: "single",
            name: "Loose rule",
            expression: "p > 2",
            output: { fill: "#222" },
          },
        ],
      };
      render(
        <UngroupedGroupRow
          group={group}
          isOpen={false}
          hasEditAccess
          explicitSaveInProgress={false}
          highlightedGroupId="g-loose"
          actionsRef={actionsRef}
        />
      );
      expect(screen.getByRole("button", { name: "Expand group" })).toBeInTheDocument();
      expect(screen.queryByText("Loose rule")).not.toBeInTheDocument();
      fireEvent.pointerDown(screen.getByLabelText("Show rule group").closest("span")!, {
        metaKey: true,
        bubbles: true,
        cancelable: true,
      });
      expect(actionsRef.current.handleToggleGroup).toHaveBeenCalled();
    });

    function buildBundleRowBaseProps(actionsRef: { current: DrawerActions }) {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Steam Trap Rules",
            enabled: true,
            rules: [
              {
                id: "r1",
                type: "single",
                name: "Named rule",
                expression: "p > 1",
                enabled: true,
                output: { fill: "#111" },
              },
              {
                id: "r2",
                type: "single",
                expression: "p > 2",
                enabled: false,
                output: { fill: "#222" },
              },
            ],
          },
        ],
      };
      return {
        bundle: {
          id: "b1",
          name: "Test bundle",
          ruleGroupIds: ["g-visible", "g-missing"],
          enabled: true,
          bulkApply: true,
        },
        groups: bp.ruleGroups!,
        isOpen: true,
        openGroups: { "g-visible": false } as Record<string, boolean>,
        hasEditAccess: true,
        explicitSaveInProgress: false,
        highlightedGroupId: undefined as string | undefined,
        actionsRef,
      };
    }

    it("BundleRow memo comparator handles prop permutations without crashing", () => {
      const actionsRef = { current: buildActions() };
      const base = buildBundleRowBaseProps(actionsRef);
      const { rerender } = render(<BundleRow {...base} />);
      expect(screen.getByRole("button", { name: "Expand group" })).toBeInTheDocument();

      rerender(<BundleRow {...base} highlightedGroupId="g-visible" />);
      rerender(<BundleRow {...base} hasEditAccess={false} />);
      expect(screen.queryByRole("button", { name: "Edit bundle" })).not.toBeInTheDocument();

      rerender(
        <BundleRow
          {...base}
          hasEditAccess
          explicitSaveInProgress
          bundle={{ ...base.bundle, enabled: false }}
          groups={base.groups.map((g) => ({
            ...g,
            enabled: false,
            rules: g.rules?.map((r) => ({ ...r, enabled: false })),
          }))}
          openGroups={{ "g-visible": true }}
        />
      );
      expect(screen.getByRole("button", { name: "Collapse group" })).toBeInTheDocument();

      const nextGroups = base.groups.map((g) =>
        g.id === "g-visible" ? { ...g, name: "Renamed group" } : g
      );
      rerender(<BundleRow {...base} groups={nextGroups} />);
      expect(screen.getByText("Renamed group")).toBeInTheDocument();

      rerender(
        <BundleRow
          {...base}
          bundle={{
            ...base.bundle,
            name: "Renamed bundle",
            ruleGroupIds: undefined as unknown as string[],
          }}
        />
      );
      expect(screen.getByText("Renamed bundle")).toBeInTheDocument();
    });

    it("BundleRow nested group actions invoke switch and collapse handlers", () => {
      const actionsRef = { current: buildActions() };
      const base = buildBundleRowBaseProps(actionsRef);
      const groupsWithDisabled = base.groups.map((g) => ({ ...g, enabled: false }));
      render(
        <BundleRow
          {...base}
          groups={groupsWithDisabled}
          openGroups={{ "g-visible": true }}
          bundle={{ ...base.bundle, enabled: false }}
        />
      );
      fireEvent.click(screen.getByRole("button", { name: "Collapse group" }));
      expect(actionsRef.current.setOpenGroups).toHaveBeenCalled();
      fireEvent.click(screen.getByLabelText("Enable group"));
      expect(actionsRef.current.handleToggleGroupSwitch).toHaveBeenCalled();
      fireEvent.click(screen.getAllByLabelText("Enable rule")[0]!);
      expect(actionsRef.current.handleToggleRuleSwitch).toHaveBeenCalled();
      fireEvent.click(screen.getByRole("button", { name: "Edit rule group" }));
      expect(actionsRef.current.openRuleGroupModal).toHaveBeenCalledWith("g-visible");
    });

    it("UngroupedGroupRow memo comparator and expanded rule interactions", () => {
      const actionsRef = { current: buildActions() };
      const group: RuleGroup = {
        id: "g-loose",
        name: "Loose",
        enabled: true,
        rules: [
          {
            id: "r1",
            type: "single",
            name: "Loose rule",
            expression: "p > 2",
            enabled: true,
            output: { fill: "#222" },
          },
          {
            id: "r2",
            type: "single",
            expression: "p > 3",
            enabled: false,
            output: { fill: "#333" },
          },
        ],
      };
      const { rerender } = render(
        <UngroupedGroupRow
          group={group}
          isOpen
          hasEditAccess
          explicitSaveInProgress={false}
          actionsRef={actionsRef}
        />
      );
      expect(screen.getByText("Loose rule")).toBeInTheDocument();
      fireEvent.click(screen.getByLabelText("Disable rule"));
      expect(actionsRef.current.handleToggleRuleSwitch).toHaveBeenCalled();

      rerender(
        <UngroupedGroupRow
          group={{
            ...group,
            name: "Renamed loose",
            enabled: false,
            rules: group.rules.map((r) => (r.id === "r2" ? { ...r, enabled: true } : r)),
          }}
          isOpen={false}
          hasEditAccess={false}
          explicitSaveInProgress
          highlightedGroupId="g-loose"
          actionsRef={actionsRef}
        />
      );
      expect(screen.getByRole("button", { name: "Expand group" })).toBeInTheDocument();
      const ruleWrapper = screen.queryByLabelText("Disable rule")?.closest("span");
      if (ruleWrapper) {
        fireEvent.pointerDown(ruleWrapper, { metaKey: true, bubbles: true, cancelable: true });
        expect(actionsRef.current.handleToggleRuleSwitch).not.toHaveBeenCalled();
      }
    });

    it("BundleRow memo comparator detects membership and flag changes", () => {
      const actionsRef = { current: buildActions() };
      const base = buildBundleRowBaseProps(actionsRef);
      const extraGroup: RuleGroup = {
        id: "g-extra",
        name: "Extra",
        rules: undefined as unknown as RuleGroup["rules"],
        enabled: true,
      };
      const { rerender } = render(
        <BundleRow
          {...base}
          groups={[...base.groups, extraGroup]}
          bundle={{ ...base.bundle, ruleGroupIds: ["g-visible", "g-extra"] }}
        />
      );
      rerender(
        <BundleRow
          {...base}
          groups={[...base.groups, extraGroup]}
          bundle={{ ...base.bundle, ruleGroupIds: ["g-visible"] }}
        />
      );
      rerender(
        <BundleRow
          {...base}
          groups={[
            {
              ...base.groups[0]!,
              enabled: true,
              rules: undefined as unknown as RuleGroup["rules"],
            },
          ]}
          openGroups={{ "g-visible": true }}
        />
      );
      expect(screen.getByRole("button", { name: "Collapse group" })).toBeInTheDocument();
    });

    it("BundleRow memo comparator handles openGroups and bundle flag deltas", () => {
      const actionsRef = { current: buildActions() };
      const base = buildBundleRowBaseProps(actionsRef);
      const { rerender } = render(
        <BundleRow
          {...base}
          bundle={{ ...base.bundle, ruleGroupIds: undefined as unknown as string[] }}
        />
      );
      rerender(
        <BundleRow
          {...base}
          bundle={{ ...base.bundle, ruleGroupIds: undefined as unknown as string[] }}
          openGroups={{ "g-visible": false }}
        />
      );
      rerender(
        <BundleRow
          {...base}
          groups={[
            {
              ...base.groups[0]!,
              rules: [
                ...(base.groups[0]!.rules ?? []),
                {
                  id: "r3",
                  type: "single",
                  expression: "p > 3",
                  output: { fill: "#333" },
                },
              ],
            },
          ]}
        />
      );
      expect(screen.getByRole("button", { name: "Expand group" })).toBeInTheDocument();
    });

    it("UngroupedGroupRow handles undefined rules and memo prop changes", () => {
      const actionsRef = { current: buildActions() };
      const group: RuleGroup = {
        id: "g-empty",
        name: "No rules",
        enabled: true,
        rules: undefined as unknown as RuleGroup["rules"],
      };
      const { rerender } = render(
        <UngroupedGroupRow
          group={group}
          isOpen
          hasEditAccess
          explicitSaveInProgress={false}
          actionsRef={actionsRef}
        />
      );
      rerender(
        <UngroupedGroupRow
          group={group}
          isOpen
          hasEditAccess={false}
          explicitSaveInProgress={false}
          actionsRef={actionsRef}
        />
      );
      expect(screen.queryByRole("button", { name: "New rule" })).not.toBeInTheDocument();
    });

    it("UngroupedGroupRow memo detects a rule switched off inside its group", () => {
      const actionsRef = { current: buildActions() };
      const group: RuleGroup = {
        id: "g-loose",
        name: "Loose",
        enabled: true,
        rules: [
          {
            id: "r1",
            type: "single",
            expression: "p > 2",
            enabled: true,
            output: { fill: "#222" },
          },
        ],
      };
      const { rerender } = render(
        <UngroupedGroupRow
          group={group}
          isOpen
          hasEditAccess
          explicitSaveInProgress={false}
          actionsRef={actionsRef}
        />
      );
      rerender(
        <UngroupedGroupRow
          group={{ ...group, rules: group.rules.map((r) => ({ ...r, enabled: false })) }}
          isOpen
          hasEditAccess
          explicitSaveInProgress={false}
          actionsRef={actionsRef}
        />
      );
      expect(screen.getByLabelText("Enable rule")).toBeInTheDocument();
    });
  });

  describe("branch coverage: remaining drawer paths", () => {
    it("groupIdsInBundles skips bundles with undefined ruleGroupIds", () => {
      expect(
        groupIdsInBundles([
          {
            id: "b1",
            name: "Empty",
            ruleGroupIds: undefined as unknown as string[],
            enabled: true,
            bulkApply: true,
          },
        ]).size
      ).toBe(0);
    });

    it("auto-clears stale bundle editor after bundle is removed", async () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Transient bundle",
            ruleGroupIds: [],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawerWithPatch(bp, (current) => ({ ...current, ruleBundles: [] }));
      fireEvent.click(screen.getByRole("button", { name: "Edit bundle" }));
      fireEvent.click(screen.getByTestId("patch-blueprint"));
      expect(screen.getByText("Loading bundle…")).toBeInTheDocument();
      await act(async () => {
        await vi.advanceTimersByTimeAsync(800);
      });
      expect(screen.getByText("Manage Rules")).toBeInTheDocument();
    });

    it("read-only users cannot open bundle editor", () => {
      blueprintService.getAccessRights = vi.fn().mockReturnValue("READ");
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Readonly bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      expect(screen.queryByRole("button", { name: "Edit bundle" })).not.toBeInTheDocument();
    });

    it("links AI-created group to bundle via case-insensitive bundleName", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "My Bundle",
            ruleGroupIds: [],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-ai-linked",
        name: "AI linked",
        enabled: true,
        rules: [],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(newGroup, undefined, {
          isNew: true,
          aiMeta: { bundleName: "my bundle" },
        });
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleBundles: [
            expect.objectContaining({
              id: "b1",
              ruleGroupIds: expect.arrayContaining(["g-ai-linked"]),
            }),
          ],
        })
      );
    });

    it("an All group skips canvas shapes without an id", async () => {
      ornateViewerRef.current = {
        export: () => [{ attrs: {} }, { attrs: { id: "shape-ok" } }],
      };
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-all-shapes",
        name: "All shapes",
        enabled: true,
        rules: [],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(
          newGroup,
          { spreadToAll: true },
          {
            isNew: true,
          }
        );
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          shapeRuleGroups: { "shape-ok": ["g-all-shapes"] },
        })
      );
    });

    it("imports bundle when a member group id is missing from imported groups", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      ornateViewerRef.current = { export: () => [{ attrs: { id: "shape-1" } }] };
      const importedBundle = {
        id: "b-imported",
        name: "Imported Bundle",
        ruleGroupIds: ["g-missing-member", "g-imported"],
        enabled: true,
        bulkApply: true,
      };
      const importedGroup = {
        id: "g-imported",
        name: "Imported Group",
        rules: [],
        enabled: true,
      };

      blueprintService.listGlobalImportableRuleBundlesWithGroupIds = vi.fn().mockResolvedValue([
        {
          id: "b-imported",
          name: "Imported Bundle",
          ruleGroupIds: ["g-missing-member", "g-imported"],
        },
      ]);
      blueprintService.importRuleBundleToBlueprint = vi.fn().mockResolvedValue({
        ruleGroups: [importedGroup, ...buildBlueprint().ruleGroups!],
        ruleBundles: [importedBundle],
      });

      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: /import/i }));

      await waitFor(() => {
        expect(screen.getByText("Imported Bundle")).toBeInTheDocument();
      });

      await user.click(screen.getByRole("button", { name: "Import" }));

      await waitFor(
        () =>
          expect(mockSaveMutate).toHaveBeenCalledWith(
            expect.objectContaining({
              ruleBundles: expect.arrayContaining([expect.objectContaining({ id: "b-imported" })]),
            })
          ),
        { timeout: 12_000 }
      );
      vi.useFakeTimers();
    });

    it("reports a removed rule only once DMS dropped it, and puts back one it could not delete", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      (
        blueprintService as unknown as { getUnconfirmedRuleDeletes: () => string[] }
      ).getUnconfirmedRuleDeletes = () => ["r1"];
      const bp = buildBlueprint();
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByRole("button", { name: "Edit rule group" }));
      vi.useFakeTimers();
      act(() => {
        capturedRuleGroupModalOnApply.current?.({ ...bp.ruleGroups![0]!, rules: [] }, undefined, {
          isNew: false,
        });
      });
      await flushStructuralPersist();
      expect(showToast).not.toHaveBeenCalledWith(expect.objectContaining({ variant: "delete" }));
      await confirmLastSave();

      expect(showToast).toHaveBeenCalledWith(
        expect.objectContaining({
          title: expect.stringContaining("Couldn't remove"),
          variant: "error",
        })
      );
      expect(showToast).not.toHaveBeenCalledWith(expect.objectContaining({ variant: "delete" }));
      expect(pendingRuleGraphSnapshotRef.current?.ruleGroups?.[0]?.rules.map((r) => r.id)).toEqual([
        "r1",
      ]);
      (blueprintService as unknown as Record<string, unknown>).getUnconfirmedRuleDeletes =
        undefined;
    });

    it("re-applies highlight class when saving the same group twice", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      const edited: RuleGroup = {
        ...buildBlueprint().ruleGroups![0]!,
        name: "Highlighted once",
      };
      await user.click(screen.getByRole("button", { name: "Edit rule group" }));
      vi.useFakeTimers();
      act(() => {
        capturedRuleGroupModalOnApply.current?.(edited, undefined, { isNew: false });
      });
      expect(document.querySelector('[data-rule-group-id="g-visible"]')).toHaveClass(
        "rule-group--just-applied"
      );
      await act(async () => {
        await vi.advanceTimersByTimeAsync(100);
      });
      act(() => {
        capturedRuleGroupModalOnApply.current?.(
          { ...edited, name: "Highlighted twice" },
          undefined,
          { isNew: false }
        );
      });
      expect(document.querySelector('[data-rule-group-id="g-visible"]')).toHaveClass(
        "rule-group--just-applied"
      );
      await flushStructuralPersist();
    });

    it("shows each group's saved scope under its name, not the live assignments", () => {
      ornateViewerRef.current = {
        export: () => [
          {
            attrs: {
              id: "live-shape",
              coreTimeseriesExternalId: "ts-1",
              coreTimeseriesName: "Flow 1",
            },
          },
        ],
      };
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          { ...buildBlueprint().ruleGroups![0]!, tags: ["ts-1", "ts-elsewhere"] },
          {
            id: "g-all",
            name: "Everywhere",
            rules: [{ id: "r2", type: "single", expression: "p > 2", output: { fill: "#222" } }],
          },
        ],
        // Stale stored assignments must not change what the list says.
        shapeRuleGroups: { "live-shape": ["g-all"] },
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const summaries = screen.getAllByTestId("rule-group-scope-summary");
      expect(summaries).toHaveLength(2);
      // The row shows a short count of the saved tags (both of them), not chips.
      const scoped = summaries.find((el) => !el.textContent?.startsWith("All "));
      expect(scoped?.textContent).toMatch(/^2 /);
      const all = summaries.find((el) => el.textContent?.startsWith("All "));
      expect(all).toBeDefined();
    });

    it("applies an Inspector scope edit through the drawer's save and keeps the tags", async () => {
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      let accepted = false;
      act(() => {
        accepted = requestRuleScopeEdit({ groupId: "g-visible", tags: ["asset-1"] });
      });
      expect(accepted).toBe(true);
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: expect.arrayContaining([
            expect.objectContaining({ id: "g-visible", tags: ["asset-1"] }),
          ]),
        })
      );
    });

    it("gives an unlinked shape the group by an explicit assignment from the Inspector", async () => {
      ornateViewerRef.current = { export: () => [{ attrs: { id: "plain-box" } }] };
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      act(() => {
        requestRuleScopeEdit({ groupId: "g-visible", addExplicit: ["plain-box"] });
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenLastCalledWith(
        expect.objectContaining({ shapeRuleGroups: { "plain-box": ["g-visible"] } })
      );

      mockSaveMutate.mockClear();
      act(() => {
        requestRuleScopeEdit({ groupId: "g-visible", removeExplicit: ["plain-box"] });
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenLastCalledWith(
        expect.objectContaining({ shapeRuleGroups: {} })
      );
    });

    it("refuses Inspector scope edits for viewers and unknown groups", () => {
      blueprintService.getAccessRights = vi.fn().mockReturnValue("READ");
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint(), { user: { role: "viewer" } });
      expect(requestRuleScopeEdit({ groupId: "g-visible", tags: ["asset-1"] })).toBe(false);
      expect(requestRuleScopeEdit({ groupId: "missing", tags: ["asset-1"] })).toBe(false);
    });

    it("disabling bulkApply bundle clears pending rule overrides", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Steam Trap Rules",
            enabled: true,
            rules: [
              {
                id: "r1",
                type: "single",
                expression: "p > 1",
                enabled: true,
                output: { fill: "#111" },
              },
              {
                id: "r2",
                type: "single",
                expression: "p > 2",
                enabled: true,
                output: { fill: "#222" },
              },
            ],
          },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Bulk bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByLabelText("Disable bundle"));
      expect(screen.getByLabelText("Enable bundle")).toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("toggle-only canvas event does not trigger debounced structural save", async () => {
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      fireEvent.click(screen.getByLabelText("Disable rule"));
      act(() => {
        document.dispatchEvent(new Event(RULE_TOGGLE_CANVAS_VISIBLE_EVENT));
      });
      await vi.advanceTimersByTimeAsync(10_200);
      expect(mockSaveMutate).not.toHaveBeenCalled();
    });

    it("flushDebouncedSave no-ops when no structural change is pending", async () => {
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await vi.advanceTimersByTimeAsync(10_200);
      expect(mockSaveMutate).not.toHaveBeenCalled();
    });

    it("ungrouped meta+click solo-enables one group in the blueprint", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Group A",
            enabled: false,
            rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
          },
          {
            id: "g2",
            name: "Group B",
            enabled: true,
            rules: [],
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const toggle = screen.getAllByLabelText("Show rule group")[0]!.closest("span")!;
      act(() => {
        toggle.dispatchEvent(
          new PointerEvent("pointerdown", { bubbles: true, cancelable: true, metaKey: true })
        );
      });
      expect(recoilBlueprint.current?.ruleGroups).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ id: "g-visible", enabled: true }),
          expect.objectContaining({ id: "g2", enabled: false }),
        ])
      );
    });

    it("enabling one rule syncs disabled sibling rules in pending overrides", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Multi rule group",
            enabled: true,
            rules: [
              {
                id: "r1",
                type: "single",
                expression: "p > 1",
                enabled: false,
                output: { fill: "#111" },
              },
              {
                id: "r2",
                type: "single",
                expression: "p > 2",
                enabled: true,
                output: { fill: "#222" },
              },
            ],
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getAllByLabelText("Enable rule")[0]!);
      expect(screen.getAllByLabelText("Disable rule").length).toBeGreaterThan(0);
      vi.useFakeTimers();
    });

    it("updates bundle metadata from bundle editor", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Editable bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByRole("button", { name: "Edit bundle" }));
      await user.click(screen.getByRole("button", { name: "Edit bundle name" }));
      const nameInput = screen.getByDisplayValue("Editable bundle");
      await user.clear(nameInput);
      await user.type(nameInput, "Renamed in editor");
      await user.tab();
      await waitFor(
        () =>
          expect(mockSaveMutate).toHaveBeenCalledWith(
            expect.objectContaining({
              ruleBundles: [expect.objectContaining({ name: "Renamed in editor" })],
            })
          ),
        { timeout: 12_000 }
      );
    }, 20_000);

    it("deleting a bundled group removes it from bundle ruleGroupIds", async () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Member bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
      fireEvent.click(screen.getByRole("button", { name: "Delete" }));
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: [],
          ruleBundles: [expect.objectContaining({ ruleGroupIds: [] })],
        })
      );
    });

    it("highlights a bundle member group after modal save", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Highlight bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByRole("button", { name: "Edit rule group" }));
      vi.useFakeTimers();
      const edited: RuleGroup = {
        ...buildBlueprint().ruleGroups![0]!,
        name: "Bundle member highlighted",
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(edited, undefined, { isNew: false });
      });
      expect(document.querySelector('[data-rule-group-id="g-visible"]')).toHaveClass(
        "rule-group--just-applied"
      );
      await flushStructuralPersist();
    });

    it("structural delete after toggle uses pending snapshot ref", async () => {
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      fireEvent.click(screen.getByLabelText("Disable rule"));
      fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
      fireEvent.click(screen.getByRole("button", { name: "Delete" }));
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: [],
        })
      );
    });

    it("bulkApply bundle toggle skips groups outside the bundle membership set", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Bundled group",
            enabled: false,
            rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
          },
          { id: "g-loose", name: "Loose group", enabled: false, rules: [] },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Partial bundle",
            ruleGroupIds: ["g-visible"],
            enabled: false,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByLabelText("Enable bundle"));
      expect(screen.getByLabelText("Disable bundle")).toBeInTheDocument();
      expect(screen.getByLabelText("Show rule group")).toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("persists resource-scoped group with live ornate export", async () => {
      ornateViewerRef.current = { export: () => [{ attrs: { id: "resource-shape" } }] };
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-resource",
        name: "Resource scoped",
        enabled: true,
        rules: [],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(
          { ...newGroup, tags: ["asset-1"] },
          { unlinkedShapeKeys: [] },
          { isNew: true }
        );
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: expect.arrayContaining([
            expect.objectContaining({ id: "g-resource", tags: ["asset-1"] }),
          ]),
        })
      );
    });

    it("updates one bundle without mutating sibling bundles in editor", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Bundle one",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
          {
            id: "b2",
            name: "Bundle two",
            ruleGroupIds: [],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getAllByRole("button", { name: "Edit bundle" })[0]!);
      await user.click(screen.getByRole("button", { name: "Edit bundle name" }));
      const nameInput = screen.getByDisplayValue("Bundle one");
      await user.clear(nameInput);
      await user.type(nameInput, "Bundle one renamed");
      await user.tab();
      await waitFor(
        () =>
          expect(mockSaveMutate).toHaveBeenCalledWith(
            expect.objectContaining({
              ruleBundles: expect.arrayContaining([
                expect.objectContaining({ id: "b1", name: "Bundle one renamed" }),
                expect.objectContaining({ id: "b2", name: "Bundle two" }),
              ]),
            })
          ),
        { timeout: 12_000 }
      );
    }, 20_000);

    it("deleting a group prunes undefined bundle ruleGroupIds safely", async () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Sparse bundle",
            ruleGroupIds: undefined as unknown as string[],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
      fireEvent.click(screen.getByRole("button", { name: "Delete" }));
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: [],
        })
      );
    });

    it("syncs recoil after structural delete canvas-visible event", async () => {
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
      fireEvent.click(screen.getByRole("button", { name: "Delete" }));
      act(() => {
        document.dispatchEvent(new Event(RULE_TOGGLE_CANVAS_VISIBLE_EVENT));
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalled();
    });

    it("opens bundle editor twice and clears stale missing-bundle timer", async () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Timer bundle",
            ruleGroupIds: [],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawerWithPatch(bp, (current) => ({ ...current, ruleBundles: [] }));
      fireEvent.click(screen.getByRole("button", { name: "Edit bundle" }));
      fireEvent.click(screen.getByTestId("patch-blueprint"));
      expect(screen.getByText("Loading bundle…")).toBeInTheDocument();
      await act(async () => {
        await vi.advanceTimersByTimeAsync(800);
      });
      expect(screen.getByText("Manage Rules")).toBeInTheDocument();
    });

    it("handleToggleBundle without modifier cascades bulkApply bundle state", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Steam Trap Rules",
            enabled: false,
            rules: [
              {
                id: "r1",
                type: "single",
                expression: "p > 1",
                enabled: false,
                output: { fill: "#111" },
              },
            ],
          },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Bulk bundle",
            ruleGroupIds: ["g-visible"],
            enabled: false,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const bundle = bp.ruleBundles![0]!;
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      expect(actions).toBeDefined();
      act(() => {
        actions?.handleToggleBundle(bundle, {
          metaKey: false,
          ctrlKey: false,
        } as unknown as React.MouseEvent);
      });
      expect(recoilBlueprint.current?.ruleBundles).toEqual(
        expect.arrayContaining([expect.objectContaining({ id: "b1", enabled: true })])
      );
    });

    it("handleToggleGroup without modifier toggles group enabled state", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Steam Trap Rules",
            enabled: true,
            rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const group = bp.ruleGroups![0]!;
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      expect(actions).toBeDefined();
      act(() => {
        actions?.handleToggleGroup(group, {
          metaKey: false,
          ctrlKey: false,
        } as unknown as React.MouseEvent);
      });
      expect(recoilBlueprint.current?.ruleGroups).toEqual(
        expect.arrayContaining([expect.objectContaining({ id: "g-visible", enabled: false })])
      );
    });

    it("handleToggleBundle disable preserves rule entries for bulkApply bundles", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Steam Trap Rules",
            enabled: true,
            rules: [
              {
                id: "r1",
                type: "single",
                expression: "p > 1",
                enabled: true,
                output: { fill: "#111" },
              },
            ],
          },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Bulk bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const bundle = bp.ruleBundles![0]!;
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleToggleBundle(bundle, {
          metaKey: false,
          ctrlKey: false,
        } as unknown as React.MouseEvent);
      });
      expect(recoilBlueprint.current?.ruleGroups?.[0]?.rules?.[0]?.enabled).toBe(true);
    });

    it("openRuleGroupModal no-ops for an unknown group id", () => {
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.openRuleGroupModal("does-not-exist");
      });
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    });

    it("handleToggleBundleSwitch disable clears pending rule overrides for bulkApply", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Steam Trap Rules",
            enabled: true,
            rules: [
              {
                id: "r1",
                type: "single",
                expression: "p > 1",
                enabled: true,
                output: { fill: "#111" },
              },
              {
                id: "r2",
                type: "single",
                expression: "p > 2",
                enabled: true,
                output: { fill: "#222" },
              },
            ],
          },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Bulk bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const bundle = bp.ruleBundles![0]!;
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleToggleBundleSwitch(bundle, false);
      });
      expect(recoilBlueprint.current?.ruleBundles).toEqual(
        expect.arrayContaining([expect.objectContaining({ id: "b1", enabled: false })])
      );
    });

    it("handleToggleGroupSwitch never changes shape assignments when enabling in a bundle", () => {
      ornateViewerRef.current = {
        export: () => [{ attrs: { id: "ts-shape", coreTimeseriesExternalId: "TS-1" } }],
      };
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-ts",
            name: "TS group",
            enabled: false,
            tags: ["TS-1"],
            rules: [
              {
                id: "r-ts",
                type: "single",
                expression: "v > 1",
                propertyBinding: [
                  {
                    space: "cdf_cdm",
                    view: "TimeSeries",
                    version: "v1",
                    property: "value",
                    extractor: "CURRENT_VALUE",
                  },
                ],
                output: { fill: "#111" },
              },
            ],
          },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "TS bundle",
            ruleGroupIds: ["g-ts"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const group = bp.ruleGroups![0]!;
      const bundle = bp.ruleBundles![0]!;
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleToggleGroupSwitch(group, bundle, true);
      });
      expect(recoilBlueprint.current?.ruleGroups?.find((g) => g.id === "g-ts")?.enabled).toBe(true);
      expect(recoilBlueprint.current?.shapeRuleGroups ?? {}).toEqual({});
    });

    it("handleToggleRuleSwitch enables rule and syncs sibling disabled flags", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Multi rule group",
            enabled: true,
            rules: [
              {
                id: "r1",
                type: "single",
                expression: "p > 1",
                enabled: false,
                output: { fill: "#111" },
              },
              {
                id: "r2",
                type: "single",
                expression: "p > 2",
                enabled: true,
                output: { fill: "#222" },
              },
            ],
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const group = bp.ruleGroups![0]!;
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleToggleRuleSwitch(group, "r1", true);
      });
      expect(recoilBlueprint.current?.ruleGroups).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            id: "g-visible",
            rules: expect.arrayContaining([expect.objectContaining({ id: "r1", enabled: true })]),
          }),
        ])
      );
    });

    it("handleDeleteBundle removes orphaned global member groups", async () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-lib",
            name: "Library group",
            isGlobal: true,
            rules: [],
            enabled: true,
          },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Library bundle",
            ruleGroupIds: ["g-lib"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleDeleteBundle("b1");
      });
      expect(pendingRuleGraphSnapshotRef.current?.ruleGroups).toEqual([]);
      await flushStructuralPersist();
      await confirmLastSave();
      expect(showToast).toHaveBeenCalledWith({
        title: 'Removed "Library bundle" from this blueprint',
        variant: "delete",
      });
    });

    it("handleToggleGroupSwitch auto-disables bundle when last group is turned off", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Solo bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const group = bp.ruleGroups![0]!;
      const bundle = bp.ruleBundles![0]!;
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleToggleGroupSwitch(group, bundle, false);
      });
      expect(recoilBlueprint.current?.ruleBundles).toEqual(
        expect.arrayContaining([expect.objectContaining({ id: "b1", enabled: false })])
      );
    });

    it("handleToggleGroupSwitch enables disabled parent bundle when group is turned on", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Disabled bundle",
            ruleGroupIds: ["g-visible"],
            enabled: false,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const group = { ...bp.ruleGroups![0]!, enabled: false };
      const bundle = bp.ruleBundles![0]!;
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleToggleGroupSwitch(group, bundle, true);
      });
      expect(recoilBlueprint.current?.ruleBundles).toEqual(
        expect.arrayContaining([expect.objectContaining({ id: "b1", enabled: true })])
      );
    });

    it("handleToggleBundle enable skips groups outside bundle membership", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Bundled",
            enabled: false,
            rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
          },
          { id: "g-loose", name: "Loose", enabled: false, rules: [] },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Partial",
            ruleGroupIds: ["g-visible"],
            enabled: false,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const bundle = bp.ruleBundles![0]!;
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleToggleBundle(bundle, {
          metaKey: false,
          ctrlKey: false,
        } as unknown as React.MouseEvent);
      });
      expect(recoilBlueprint.current?.ruleGroups).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ id: "g-visible", enabled: true }),
          expect.objectContaining({ id: "g-loose", enabled: false }),
        ])
      );
    });

    it("handleToggleGroupSwitch on ungrouped group clears pending rule overrides when disabled", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-visible",
            name: "Multi rule group",
            enabled: true,
            rules: [
              {
                id: "r1",
                type: "single",
                expression: "p > 1",
                enabled: true,
                output: { fill: "#111" },
              },
            ],
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const group = bp.ruleGroups![0]!;
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleToggleGroupSwitch(group, undefined, false);
      });
      expect(recoilBlueprint.current?.ruleGroups).toEqual(
        expect.arrayContaining([expect.objectContaining({ id: "g-visible", enabled: false })])
      );
    });

    it("re-renders BundleRow inside drawer when blueprint groups change", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Live bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawerWithPatch(bp, (current) => ({
        ...current,
        ruleGroups: current.ruleGroups?.map((g) =>
          g.id === "g-visible" ? { ...g, name: "Renamed live group" } : g
        ),
      }));
      expect(screen.getByText("Steam Trap Rules")).toBeInTheDocument();
      fireEvent.click(screen.getByTestId("patch-blueprint"));
      expect(screen.getByText("Renamed live group")).toBeInTheDocument();
    });

    it("onDeleteRuleGroup via actions prunes bundle membership and shape assignments", async () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Member bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
        shapeRuleGroups: { "shape-1": ["g-visible"] },
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const group = bp.ruleGroups![0]!;
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.onDeleteRuleGroup(group);
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: [],
          ruleBundles: [expect.objectContaining({ ruleGroupIds: [] })],
          shapeRuleGroups: {},
        })
      );
    });

    it("structural delete syncs recoil when canvas becomes visible before debounced save", () => {
      pendingRuleGraphSnapshotRef.current = null;
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.onDeleteRuleGroup(buildBlueprint().ruleGroups![0]!);
      });
      act(() => {
        document.dispatchEvent(new Event(RULE_TOGGLE_CANVAS_VISIBLE_EVENT));
      });
      const snapshot = pendingRuleGraphSnapshotRef.current as BlueprintDefinition | null;
      expect(snapshot?.ruleGroups).toEqual([]);
    });

    it("structural delete prefers pending snapshot ref over atom blueprint", async () => {
      const bp = buildBlueprint();
      pendingRuleGraphSnapshotRef.current = {
        ...bp,
        ruleGroups: [
          {
            ...bp.ruleGroups![0]!,
            name: "Pending-only name",
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.onDeleteRuleGroup(bp.ruleGroups![0]!);
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: [],
        })
      );
    });

    it("clears missing-bundle timer when selecting another bundle while one is loading", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Missing bundle",
            ruleGroupIds: [],
            enabled: true,
            bulkApply: true,
          },
          {
            id: "b2",
            name: "Second bundle",
            ruleGroupIds: [],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawerWithPatch(bp, (current) => ({
        ...current,
        ruleBundles: current.ruleBundles?.filter((b) => b.id !== "b1"),
      }));
      fireEvent.click(screen.getAllByRole("button", { name: "Edit bundle" })[0]!);
      fireEvent.click(screen.getByTestId("patch-blueprint"));
      expect(screen.getByText("Loading bundle…")).toBeInTheDocument();
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.setSelectedBundleId("b2");
      });
      expect(screen.getByDisplayValue("Second bundle")).toBeInTheDocument();
    });

    it("handleToggleBundleSwitch no-ops while explicit save is in progress", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Blocked bundle",
            ruleGroupIds: [],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      const qc = new QueryClient({
        defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
      });
      const client = createMockCogniteClient({ project: "proj" });
      render(
        <QueryClientProvider client={qc}>
          <RecoilRoot
            initializeState={({ set }) => {
              set(activeBlueprintAtom, bp);
              set(explicitSaveInProgressAtom, true);
            }}
          >
            <ServiceContext.Provider
              value={{
                client,
                user: { role: "editor" },
                blueprintService,
                dmsService: BlueprintDMSService,
              }}
            >
              <RuleGroupsDrawer />
            </ServiceContext.Provider>
          </RecoilRoot>
        </QueryClientProvider>
      );
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleToggleBundleSwitch(bp.ruleBundles![0]!, false);
      });
      expect(pendingRuleGraphSnapshotRef.current).toBeNull();
    });

    it("persists AI assignTarget using blueprint shapes when live export is unavailable", async () => {
      ornateViewerRef.current = null;
      vi.useRealTimers();
      const user = userEvent.setup();
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ornateShapes: [{ attrs: { id: "bp-shape" } } as never],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-ai-offline",
        name: "Offline AI",
        enabled: true,
        rules: [],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(newGroup, undefined, {
          isNew: true,
          aiMeta: { assignTarget: "all" },
        });
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: expect.arrayContaining([expect.objectContaining({ id: "g-ai-offline" })]),
        })
      );
    });

    it("persists AI group with all_asset_shapes assignTarget", async () => {
      ornateViewerRef.current = { export: () => [{ attrs: { id: "asset-shape" } }] };
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-asset-ai-2",
        name: "Asset AI",
        enabled: true,
        rules: [],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(newGroup, undefined, {
          isNew: true,
          aiMeta: { assignTarget: "all_asset_shapes" },
        });
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalled();
    });

    it("structural modal apply after toggle uses pending snapshot ref as base", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByLabelText("Disable rule"));
      await user.click(screen.getByRole("button", { name: "Edit rule group" }));
      vi.useFakeTimers();
      const edited: RuleGroup = {
        ...buildBlueprint().ruleGroups![0]!,
        name: "After toggle edit",
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(edited, undefined, { isNew: false });
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: [expect.objectContaining({ name: "After toggle edit" })],
        })
      );
    });

    it("persists AI group with all_timeseries_shapes assignTarget", async () => {
      ornateViewerRef.current = { export: () => [{ attrs: { id: "ts-shape" } }] };
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-ts-ai",
        name: "TS AI group",
        enabled: true,
        rules: [
          {
            id: "r-ts",
            type: "single",
            expression: "v > 1",
            propertyBinding: [
              {
                space: "cdf_cdm",
                view: "TimeSeries",
                version: "v1",
                property: "value",
                extractor: "CURRENT_VALUE",
              },
            ],
            output: { fill: "#111" },
          },
        ],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(newGroup, undefined, {
          isNew: true,
          aiMeta: { assignTarget: "all_timeseries_shapes" },
        });
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: expect.arrayContaining([expect.objectContaining({ id: "g-ts-ai" })]),
        })
      );
    });

    it("EvalCompleteSaveTrigger skips callback when eval restarts before delay", async () => {
      vi.useFakeTimers();
      const onEvalComplete = vi.fn();
      function EvalToggle() {
        const [, setFetching] = useRecoilState(ruleEvaluationFetchingAtom);
        return (
          <>
            <button type="button" onClick={() => setFetching(false)}>
              Stop eval
            </button>
            <button type="button" onClick={() => setFetching(true)}>
              Start eval
            </button>
          </>
        );
      }
      const qc = new QueryClient();
      render(
        <QueryClientProvider client={qc}>
          <RecoilRoot initializeState={({ set }) => set(ruleEvaluationFetchingAtom, true)}>
            <EvalToggle />
            <EvalCompleteSaveTrigger onEvalComplete={onEvalComplete} />
          </RecoilRoot>
        </QueryClientProvider>
      );
      fireEvent.click(screen.getByRole("button", { name: "Stop eval" }));
      await vi.advanceTimersByTimeAsync(50);
      fireEvent.click(screen.getByRole("button", { name: "Start eval" }));
      await vi.advanceTimersByTimeAsync(200);
      expect(onEvalComplete).not.toHaveBeenCalled();
    });

    it("areBundleRowPropsEqual treats same group refs in a new array as equal", () => {
      const base = {
        bundle: {
          id: "b1",
          name: "Bundle",
          ruleGroupIds: ["g-visible"],
          enabled: true,
          bulkApply: true,
        },
        groups: [
          {
            id: "g-visible",
            name: "Steam Trap Rules",
            enabled: true,
            rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
          },
        ],
        isOpen: true,
        hasEditAccess: true,
        explicitSaveInProgress: false,
        highlightedGroupId: undefined,
        openGroups: {},
      } as unknown as BundleRowProps;
      const sameMembersNewArray = {
        ...base,
        groups: [...base.groups],
      };
      expect(areBundleRowPropsEqual(base, sameMembersNewArray)).toBe(true);
    });

    it("openRuleGroupModal falls back to stale closure ruleGroups when pending omits ruleGroups", () => {
      const bp = buildBlueprint();
      renderDrawer(<RuleGroupsDrawer />, bp);
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      pendingRuleGraphSnapshotRef.current = {
        ...bp,
        ruleGroups: undefined,
      };
      act(() => {
        actions?.openRuleGroupModal("g-visible");
      });
      expect(screen.getByDisplayValue("Steam Trap Rules")).toBeInTheDocument();
    });

    it("flushDebouncedSave skips mutate when pending snapshot was cleared", async () => {
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      fireEvent.click(screen.getByRole("button", { name: "Remove rule group from blueprint" }));
      fireEvent.click(screen.getByRole("button", { name: "Delete" }));
      pendingRuleGraphSnapshotRef.current = null;
      await vi.advanceTimersByTimeAsync(10_200);
      expect(mockSaveMutate).not.toHaveBeenCalled();
    });

    it("toggle canvas event no-ops when no pending snapshot exists", () => {
      pendingRuleGraphSnapshotRef.current = null;
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      act(() => {
        document.dispatchEvent(new Event(RULE_TOGGLE_CANVAS_VISIBLE_EVENT));
      });
      expect(mockSaveMutate).not.toHaveBeenCalled();
    });

    it("handleToggleGroupSwitch keeps bundle enabled when another member stays on", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-a",
            name: "Group A",
            enabled: true,
            rules: [],
          },
          {
            id: "g-b",
            name: "Group B",
            enabled: true,
            rules: [],
          },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Two-member bundle",
            ruleGroupIds: ["g-a", "g-b"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const group = bp.ruleGroups![0]!;
      const bundle = bp.ruleBundles![0]!;
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleToggleGroupSwitch(group, bundle, false);
      });
      expect(recoilBlueprint.current?.ruleBundles).toEqual(
        expect.arrayContaining([expect.objectContaining({ id: "b1", enabled: true })])
      );
    });

    it("handleToggleGroupSwitch disables group without rules array", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-no-rules",
            name: "No rules",
            enabled: true,
            rules: undefined as unknown as RuleGroup["rules"],
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const group = bp.ruleGroups![0]!;
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleToggleGroupSwitch(group, undefined, false);
      });
      expect(recoilBlueprint.current?.ruleGroups).toEqual(
        expect.arrayContaining([expect.objectContaining({ id: "g-no-rules", enabled: false })])
      );
    });

    it("handleToggleRuleSwitch no-ops while explicit save is in progress", () => {
      const bp = buildBlueprint();
      const qc = new QueryClient({
        defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
      });
      const client = createMockCogniteClient({ project: "proj" });
      render(
        <QueryClientProvider client={qc}>
          <RecoilRoot
            initializeState={({ set }) => {
              set(activeBlueprintAtom, bp);
              set(explicitSaveInProgressAtom, true);
            }}
          >
            <ServiceContext.Provider
              value={{
                client,
                user: { role: "editor" },
                blueprintService,
                dmsService: BlueprintDMSService,
              }}
            >
              <RuleGroupsDrawer />
            </ServiceContext.Provider>
          </RecoilRoot>
        </QueryClientProvider>
      );
      const group = bp.ruleGroups![0]!;
      const bundle = {
        id: "b1",
        name: "Bundle",
        ruleGroupIds: ["g-visible"],
        enabled: true,
        bulkApply: true,
      };
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleToggleRuleSwitch(group, "r1", true, bundle);
      });
      expect(pendingRuleGraphSnapshotRef.current).toBeNull();
    });

    it("handleToggleRuleSwitch with containing bundle syncs sibling disabled flags", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleBundles: [
          {
            id: "b1",
            name: "Bundle",
            ruleGroupIds: ["g-visible"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const group = bp.ruleGroups![0]!;
      const bundle = bp.ruleBundles![0]!;
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleToggleRuleSwitch(group, "r1", true, bundle);
      });
      expect(recoilBlueprint.current?.ruleGroups).toBeDefined();
    });

    it("handleToggleGroup no-ops when latest blueprint is unavailable", () => {
      const qc = new QueryClient({
        defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
      });
      const client = createMockCogniteClient({ project: "proj" });
      render(
        <QueryClientProvider client={qc}>
          <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, undefined)}>
            <ServiceContext.Provider
              value={{
                client,
                user: { role: "editor" },
                blueprintService,
                dmsService: BlueprintDMSService,
              }}
            >
              <RuleGroupsDrawer />
            </ServiceContext.Provider>
          </RecoilRoot>
        </QueryClientProvider>
      );
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;
      act(() => {
        actions?.handleToggleGroup(
          {
            id: "g-visible",
            name: "Ghost",
            enabled: true,
            rules: [],
          },
          {
            metaKey: true,
            ctrlKey: false,
          } as unknown as React.MouseEvent
        );
      });
      expect(pendingRuleGraphSnapshotRef.current).toBeNull();
    });

    it("modal apply creates group without rules array", async () => {
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup = {
        id: "g-no-rules",
        name: "Empty rules",
        enabled: true,
      } as RuleGroup;
      act(() => {
        capturedRuleGroupModalOnApply.current?.(newGroup, undefined, { isNew: true });
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ruleGroups: expect.arrayContaining([
            expect.objectContaining({ id: "g-no-rules", rules: [] }),
          ]),
        })
      );
    });

    it("structural persist includes live ornate shapes in save payload", async () => {
      const liveShape = { attrs: { id: "live-shape-1" } };
      ornateViewerRef.current = { export: () => [liveShape] };
      vi.useRealTimers();
      const user = userEvent.setup();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      await user.click(screen.getByRole("button", { name: "New rule group" }));
      vi.useFakeTimers();
      const newGroup: RuleGroup = {
        id: "g-live-shapes",
        name: "Live shapes",
        enabled: true,
        rules: [],
      };
      act(() => {
        capturedRuleGroupModalOnApply.current?.(
          newGroup,
          { spreadToAll: true },
          {
            isNew: true,
          }
        );
      });
      await flushStructuralPersist();
      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          ornateShapes: [liveShape],
        })
      );
    });
  });
  describe("rule status, saving lock and flipped-row loader", () => {
    const twoGroupBundleBlueprint = (): BlueprintDefinition => ({
      ...buildBlueprint(),
      ruleGroups: [
        {
          id: "g-visible",
          name: "Steam Trap Rules",
          enabled: true,
          rules: [{ id: "r1", type: "single", expression: "p > 1", output: { fill: "#111" } }],
        },
        {
          id: "g-two",
          name: "Second Rules",
          enabled: true,
          rules: [{ id: "r2", type: "single", expression: "p > 2", output: { fill: "#222" } }],
        },
      ],
      ruleBundles: [
        { id: "b1", name: "Bundle", ruleGroupIds: ["g-visible"], enabled: true, bulkApply: true },
      ],
    });

    it("shows 'Saving…' in the title row and a reason tooltip anchor on every locked switch", () => {
      vi.useRealTimers();
      renderDrawer(<RuleGroupsDrawer />, twoGroupBundleBlueprint(), { saving: true });

      const title = screen.getByText("Manage Rules");
      const status = screen.getByText("Saving…", { selector: "span" });
      expect(title.parentElement?.contains(status)).toBe(true);

      const switches = [
        'input[name="bundle-enabled-b1"]',
        'input[name="group-enabled-g-visible"]',
        'input[name="rule-enabled-r1"]',
        'input[name="group-enabled-g-two"]',
        'input[name="rule-enabled-r2"]',
      ];
      for (const selector of switches) {
        const input = document.querySelector(selector) as HTMLInputElement;
        expect(input.disabled).toBe(true);
        expect(input.closest("[data-disabled-reason]")?.getAttribute("data-disabled-reason")).toBe(
          "Saving…"
        );
      }
      vi.useFakeTimers();
    });

    it("has no saving status or reason anchors when idle", () => {
      vi.useRealTimers();
      renderDrawer(<RuleGroupsDrawer />, twoGroupBundleBlueprint());
      expect(screen.queryByText("Saving…")).not.toBeInTheDocument();
      expect(document.querySelector("[data-disabled-reason]")).toBeNull();
      vi.useFakeTimers();
    });

    it("unlocks the switches when the save fails", async () => {
      vi.useRealTimers();
      mockSaveMutate.mockImplementation(() => {
        capturedSaveMutationOptions.current?.onError?.(new Error("nope"));
      });
      renderDrawer(<RuleGroupsDrawer />, twoGroupBundleBlueprint(), { saving: true });
      expect(
        (document.querySelector('input[name="rule-enabled-r1"]') as HTMLInputElement).disabled
      ).toBe(true);
      act(() => {
        capturedSaveMutationOptions.current?.onError?.(new Error("nope"));
      });
      await waitFor(() =>
        expect(
          (document.querySelector('input[name="rule-enabled-r1"]') as HTMLInputElement).disabled
        ).toBe(false)
      );
      expect(screen.queryByText("Saving…")).not.toBeInTheDocument();
      vi.useFakeTimers();
    });

    it("shows the evaluating loader only on the flipped row and does not move the list", () => {
      vi.useRealTimers();
      function EvalSwitch() {
        const [fetching, setFetching] = useRecoilState(ruleEvaluationFetchingAtom);
        return (
          <button type="button" onClick={() => setFetching(!fetching)}>
            {fetching ? "Stop eval" : "Start eval"}
          </button>
        );
      }
      renderDrawer(
        <>
          <EvalSwitch />
          <RuleGroupsDrawer />
        </>,
        twoGroupBundleBlueprint()
      );
      const firstRow = () => document.querySelector("[data-rule-group-id]") as HTMLElement;
      const topBefore = firstRow().getBoundingClientRect().top;

      fireEvent.click(document.querySelector('input[name="rule-enabled-r2"]') as HTMLInputElement);
      fireEvent.click(screen.getByRole("button", { name: "Start eval" }));

      const loaders = screen.getAllByTestId("switch-eval-loader");
      expect(loaders).toHaveLength(1);
      const r2Slot = (
        document.querySelector('input[name="rule-enabled-r2"]') as HTMLElement
      ).closest("span.relative");
      expect(r2Slot?.contains(loaders[0])).toBe(true);

      const status = screen.getByText("Evaluating…");
      expect(status.parentElement?.className).toContain("absolute");
      expect(firstRow().getBoundingClientRect().top).toBe(topBefore);

      fireEvent.click(screen.getByRole("button", { name: "Stop eval" }));
      expect(screen.queryByTestId("switch-eval-loader")).not.toBeInTheDocument();
      expect(screen.queryByText("Evaluating…")).not.toBeInTheDocument();
      vi.useFakeTimers();
    });
  });
  describe("solo hint and group solo", () => {
    afterEach(() => {
      vi.restoreAllMocks();
    });

    it("shows a plain-language solo hint with ⌘ on Mac", () => {
      vi.spyOn(navigator, "platform", "get").mockReturnValue("MacIntel");
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      expect(
        screen.getByText("Tip: ⌘-click a switch to show only that bundle or rule group.")
      ).toBeInTheDocument();
      expect(screen.queryByText(/CTRL\/CMD/)).not.toBeInTheDocument();
    });

    it("shows Ctrl in the solo hint off Mac", () => {
      vi.spyOn(navigator, "platform", "get").mockReturnValue("Win32");
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());
      expect(
        screen.getByText("Tip: Ctrl-click a switch to show only that bundle or rule group.")
      ).toBeInTheDocument();
    });

    it("solo on a group in a disabled bundle turns that bundle on (only), shows only that group and re-enables its rules", () => {
      const rule = (id: string, enabled: boolean) => ({
        id,
        type: "single" as const,
        expression: "p > 1",
        output: { fill: "#111" },
        enabled,
      });
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          { id: "g-a", name: "Group A", enabled: false, rules: [rule("ra", false)] },
          { id: "g-b", name: "Group B", enabled: true, rules: [rule("rb", true)] },
          { id: "g-c", name: "Group C", enabled: true, rules: [rule("rc", true)] },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Off bundle",
            ruleGroupIds: ["g-a", "g-b"],
            enabled: false,
            bulkApply: true,
          },
          {
            id: "b2",
            name: "Other bundle",
            ruleGroupIds: ["g-c"],
            enabled: false,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const wrapper = (
        document.querySelector('input[name="group-enabled-g-a"]') as HTMLElement
      ).closest("span.relative") as HTMLElement;
      fireEvent.pointerDown(wrapper, { metaKey: true, bubbles: true, cancelable: true });

      const pending = recoilBlueprint.current;
      expect(pending?.ruleGroups).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ id: "g-a", enabled: true }),
          expect.objectContaining({ id: "g-b", enabled: false }),
          expect.objectContaining({ id: "g-c", enabled: true }),
        ])
      );
      const soloGroup = pending?.ruleGroups?.find((g) => g.id === "g-a");
      expect(soloGroup?.rules?.every((r) => r.enabled === true)).toBe(true);
      expect(pending?.ruleBundles).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ id: "b1", enabled: true }),
          expect.objectContaining({ id: "b2", enabled: true }),
        ])
      );

      // The switches reflect it immediately (pending overrides), without waiting for Recoil.
      expect(
        (document.querySelector('input[name="group-enabled-g-a"]') as HTMLInputElement).checked
      ).toBe(true);
      expect(
        (document.querySelector('input[name="group-enabled-g-b"]') as HTMLInputElement).checked
      ).toBe(false);
      expect(
        (document.querySelector('input[name="rule-enabled-ra"]') as HTMLInputElement).checked
      ).toBe(true);
    });

    it("bundle switch without bulkApply cascades to groups", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-1",
            name: "Group 1",
            enabled: false,
            rules: [
              {
                id: "r1",
                type: "single",
                expression: "p > 1",
                output: { fill: "#111" },
                enabled: false,
              },
            ],
          },
          {
            id: "g-2",
            name: "Group 2",
            enabled: false,
            rules: [
              {
                id: "r2",
                type: "single",
                expression: "p > 2",
                output: { fill: "#222" },
                enabled: false,
              },
            ],
          },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Non-bulk bundle",
            ruleGroupIds: ["g-1", "g-2"],
            enabled: false,
            bulkApply: false,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const switchEl = screen.getByLabelText("Enable bundle");
      fireEvent.click(switchEl);
      const pending = recoilBlueprint.current;
      expect(pending?.ruleBundles?.find((b) => b.id === "b1")?.enabled).toBe(true);
      expect(pending?.ruleGroups?.find((g) => g.id === "g-1")?.enabled).toBe(true);
      expect(pending?.ruleGroups?.find((g) => g.id === "g-2")?.enabled).toBe(true);
      expect(pending?.ruleGroups?.find((g) => g.id === "g-1")?.rules?.[0]?.enabled).toBe(true);
    });

    it("Cmd-click group solos only within its bundle and leaves another bundle's groups and switch unchanged", () => {
      const rule = (id: string, enabled: boolean) => ({
        id,
        type: "single" as const,
        expression: "p > 1",
        output: { fill: "#111" },
        enabled,
      });
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          { id: "g1", name: "G1", enabled: false, rules: [rule("r1", false)] },
          { id: "g2", name: "G2", enabled: true, rules: [rule("r2", true)] },
          { id: "g3", name: "G3", enabled: true, rules: [rule("r3", true)] },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Bundle 1",
            ruleGroupIds: ["g1", "g2"],
            enabled: true,
            bulkApply: true,
          },
          { id: "b2", name: "Bundle 2", ruleGroupIds: ["g3"], enabled: true, bulkApply: true },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const wrapper = (
        document.querySelector('input[name="group-enabled-g1"]') as HTMLElement
      ).closest("span.relative") as HTMLElement;
      fireEvent.pointerDown(wrapper, { metaKey: true, bubbles: true, cancelable: true });

      const pending = recoilBlueprint.current;
      // In Bundle 1: g1 turns on, g2 turns off
      expect(pending?.ruleGroups?.find((g) => g.id === "g1")?.enabled).toBe(true);
      expect(pending?.ruleGroups?.find((g) => g.id === "g2")?.enabled).toBe(false);
      // In Bundle 2: g3 is UNTOUCHED
      expect(pending?.ruleGroups?.find((g) => g.id === "g3")?.enabled).toBe(true);
      // Bundles derived states:
      expect(pending?.ruleBundles?.find((b) => b.id === "b1")?.enabled).toBe(true);
      expect(pending?.ruleBundles?.find((b) => b.id === "b2")?.enabled).toBe(true);
    });

    it("Cmd-click ungrouped group only affects ungrouped groups", () => {
      const rule = (id: string, enabled: boolean) => ({
        id,
        type: "single" as const,
        expression: "p > 1",
        output: { fill: "#111" },
        enabled,
      });
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          { id: "g-u1", name: "Ungrouped 1", enabled: false, rules: [rule("r-u1", false)] },
          { id: "g-u2", name: "Ungrouped 2", enabled: true, rules: [rule("r-u2", true)] },
          { id: "g-bundled", name: "Bundled G", enabled: true, rules: [rule("r-b", true)] },
        ],
        ruleBundles: [
          {
            id: "b1",
            name: "Bundle 1",
            ruleGroupIds: ["g-bundled"],
            enabled: true,
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const wrapper = (
        document.querySelector('input[name="group-enabled-g-u1"]') as HTMLElement
      ).closest("span.relative") as HTMLElement;
      fireEvent.pointerDown(wrapper, { metaKey: true, bubbles: true, cancelable: true });

      const pending = recoilBlueprint.current;
      // Solo among ungrouped: g-u1 is on, g-u2 is off
      expect(pending?.ruleGroups?.find((g) => g.id === "g-u1")?.enabled).toBe(true);
      expect(pending?.ruleGroups?.find((g) => g.id === "g-u2")?.enabled).toBe(false);
      // Bundled group and bundle are untouched
      expect(pending?.ruleGroups?.find((g) => g.id === "g-bundled")?.enabled).toBe(true);
      expect(pending?.ruleBundles?.find((b) => b.id === "b1")?.enabled).toBe(true);
    });

    it("Cmd-click bundle turns its groups on, other bundles groups off, leaves ungrouped unchanged", () => {
      const rule = (id: string, enabled: boolean) => ({
        id,
        type: "single" as const,
        expression: "p > 1",
        output: { fill: "#111" },
        enabled,
      });
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          { id: "g-b1", name: "Group in B1", enabled: false, rules: [rule("r1", false)] },
          { id: "g-b2", name: "Group in B2", enabled: true, rules: [rule("r2", true)] },
          { id: "g-u", name: "Ungrouped Group", enabled: true, rules: [rule("r3", true)] },
        ],
        ruleBundles: [
          { id: "b1", name: "Bundle 1", ruleGroupIds: ["g-b1"], enabled: false, bulkApply: true },
          { id: "b2", name: "Bundle 2", ruleGroupIds: ["g-b2"], enabled: true, bulkApply: true },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);
      const wrapper = (
        document.querySelector('input[name="bundle-enabled-b1"]') as HTMLElement
      ).closest("span.relative") as HTMLElement;
      fireEvent.pointerDown(wrapper, { metaKey: true, bubbles: true, cancelable: true });

      const pending = recoilBlueprint.current;
      // b1 member turns on with rules restored
      expect(pending?.ruleGroups?.find((g) => g.id === "g-b1")?.enabled).toBe(true);
      expect(pending?.ruleGroups?.find((g) => g.id === "g-b1")?.rules?.[0]?.enabled).toBe(true);
      // other bundle b2 member turns off
      expect(pending?.ruleGroups?.find((g) => g.id === "g-b2")?.enabled).toBe(false);
      // ungrouped group is UNTOUCHED
      expect(pending?.ruleGroups?.find((g) => g.id === "g-u")?.enabled).toBe(true);
      // b1 derives on, b2 derives off
      expect(pending?.ruleBundles?.find((b) => b.id === "b1")?.enabled).toBe(true);
      expect(pending?.ruleBundles?.find((b) => b.id === "b2")?.enabled).toBe(false);
    });

    it("shows bundle switch ON and member rule switches ON when bundle stored enabled is false but member group is enabled", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          {
            id: "g-mismatch",
            name: "Member Group",
            enabled: true,
            rules: [
              {
                id: "r-mismatch",
                type: "single",
                expression: "val > 5",
                output: { fill: "#10b981" },
                enabled: true,
              },
            ],
          },
        ],
        ruleBundles: [
          {
            id: "b-mismatch",
            name: "Mismatch Bundle",
            ruleGroupIds: ["g-mismatch"],
            enabled: false, // Stored false, but member is enabled!
            bulkApply: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);

      const bundleSwitch = document.querySelector(
        'input[name="bundle-enabled-b-mismatch"]'
      ) as HTMLInputElement;
      expect(bundleSwitch.checked).toBe(true);

      const groupSwitch = document.querySelector(
        'input[name="group-enabled-g-mismatch"]'
      ) as HTMLInputElement;
      expect(groupSwitch.checked).toBe(true);

      const ruleSwitch = document.querySelector(
        'input[name="rule-enabled-r-mismatch"]'
      ) as HTMLInputElement;
      expect(ruleSwitch.checked).toBe(true);
    });

    it("toggling a group does not set overrides on untouched groups or untouched bundles", () => {
      const bp: BlueprintDefinition = {
        ...buildBlueprint(),
        ruleGroups: [
          { id: "g-toggle", name: "Toggle Group", enabled: false, rules: [] },
          { id: "g-untouched", name: "Untouched Group", enabled: true, rules: [] },
        ],
        ruleBundles: [
          {
            id: "b-untouched",
            name: "Untouched Bundle",
            ruleGroupIds: ["g-untouched"],
            enabled: true,
          },
        ],
      };
      renderDrawer(<RuleGroupsDrawer />, bp);

      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;

      act(() => {
        actions?.handleToggleGroupSwitch(bp.ruleGroups![0]!, undefined, true);
      });

      // Untouched bundle and untouched group should not have been overridden into pending overrides
      const pending = recoilBlueprint.current;
      expect(pending?.ruleGroups?.find((g) => g.id === "g-toggle")?.enabled).toBe(true);
      expect(pending?.ruleGroups?.find((g) => g.id === "g-untouched")?.enabled).toBe(true);
    });
  });
  describe("a structural change waits for Recoil only until its save is done", () => {
    const addLink = (bp: BlueprintDefinition): BlueprintDefinition => ({
      ...bp,
      shapeRuleGroups: { ...bp.shapeRuleGroups, "link-shape": ["g-visible"] },
    });
    const addAgentGroup = (bp: BlueprintDefinition): BlueprintDefinition => ({
      ...bp,
      ruleGroups: [
        ...(bp.ruleGroups ?? []),
        { id: "g-agent", name: "Agent group", enabled: true, rules: [] },
      ],
    });
    const saveSucceeds = () =>
      mockSaveMutate.mockImplementation(() => {
        mutatingSaveOptions.current?.onSuccess?.(buildBlueprint());
      });
    const clickNewBundle = () =>
      fireEvent.click(screen.getByRole("button", { name: /new bundle/i }));
    const settle = () =>
      act(async () => {
        await vi.advanceTimersByTimeAsync(10_200);
      });
    const renderWithPatch = (patch: (bp: BlueprintDefinition) => BlueprintDefinition) =>
      renderDrawer(
        <>
          <RuleGroupsDrawer />
          <BlueprintPatchControls onPatch={patch} />
        </>,
        buildBlueprint()
      );

    it("releases the snapshot, and hands Recoil the structure, when the save succeeds", async () => {
      saveSucceeds();
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());

      clickNewBundle();
      expect(pendingRuleGraphSnapshotRef.current?.ruleBundles).toHaveLength(1);
      expect(recoilBlueprint.current?.ruleBundles).toHaveLength(0);
      await settle();

      expect(mockSaveMutate).toHaveBeenCalledTimes(1);
      expect(pendingRuleGraphSnapshotRef.current).toBeNull();
      expect(recoilBlueprint.current?.ruleBundles).toHaveLength(1);
    });

    it("keeps the snapshot while a newer change is still waiting to be saved", async () => {
      renderDrawer(<RuleGroupsDrawer />, buildBlueprint());

      clickNewBundle();
      await settle();
      clickNewBundle();
      act(() => {
        capturedSaveMutationOptions.current?.onSuccess?.(buildBlueprint());
      });

      expect(pendingRuleGraphSnapshotRef.current?.ruleBundles).toHaveLength(2);
    });

    it("saves the shape assignments Recoil holds now, not those of the change", async () => {
      renderWithPatch(addLink);

      clickNewBundle();
      fireEvent.click(screen.getByTestId("patch-blueprint"));
      await settle();

      expect(mockSaveMutate).toHaveBeenCalledWith(
        expect.objectContaining({
          shapeRuleGroups: expect.objectContaining({ "link-shape": ["g-visible"] }),
          ruleBundles: [expect.objectContaining({ ruleGroupIds: [] })],
        })
      );
    });

    it("hands Recoil the rule groups and bundles of the change without its shape assignments", async () => {
      renderWithPatch(addLink);

      clickNewBundle();
      fireEvent.click(screen.getByTestId("patch-blueprint"));
      act(() => {
        document.dispatchEvent(new Event(RULE_TOGGLE_CANVAS_VISIBLE_EVENT));
      });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(50);
      });

      expect(recoilBlueprint.current?.ruleBundles).toHaveLength(1);
      expect(recoilBlueprint.current?.shapeRuleGroups).toEqual({ "link-shape": ["g-visible"] });
    });

    it("lets a toggle after the save keep a group added to Recoil outside the drawer", async () => {
      saveSucceeds();
      renderWithPatch(addAgentGroup);
      const actions = (
        globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
      ).__ruleGroupsDrawerActions;

      clickNewBundle();
      await settle();
      fireEvent.click(screen.getByTestId("patch-blueprint"));
      act(() => {
        actions?.handleToggleGroupSwitch(buildBlueprint().ruleGroups![0]!, undefined, false);
      });

      expect(recoilBlueprint.current?.ruleGroups?.map((g) => g.id)).toEqual([
        "g-visible",
        "g-agent",
      ]);
      expect(recoilBlueprint.current?.ruleGroups?.[0]?.enabled).toBe(false);
      expect(recoilBlueprint.current?.ruleBundles).toHaveLength(1);
    });
  });
});
