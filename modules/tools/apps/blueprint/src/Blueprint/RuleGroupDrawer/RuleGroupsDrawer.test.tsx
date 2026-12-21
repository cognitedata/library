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
import { act, fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { ReactNode } from "react";
import { RecoilRoot, useRecoilState, useRecoilValue } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { RuleGroupsDrawer } from "./RuleGroupsDrawer";
import type { DrawerActions } from "./ruleGroupsDrawer.types";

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

vi.mock("./RuleBindingIssueNote", () => ({ RuleBindingIssueNote: () => null }));
vi.mock("@/Blueprint/hooks/useQuery/useRuleViewKinds", () => ({
  useRuleViewKinds: () => TEST_VIEW_KINDS,
}));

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

vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast, hideToast: vi.fn() }),
}));

vi.mock("@/components/Toast", () => ({
  useToast: () => ({ showToast: vi.fn(), hideToast: vi.fn() }),
}));

vi.mock("@/Blueprint/hooks/useSelectedShapeForRules", () => ({
  useSelectedShapeForRules: () => undefined,
}));

vi.mock("@/Blueprint/providers/BlueprintContextProvider", () => ({
  useBlueprintContext: () => ({ ornateViewer: ornateViewerRef }),
}));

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
            if (options?.evaluating) set(ruleEvaluationFetchingAtom, true);
            if (options?.saving) set(explicitSaveInProgressAtom, true);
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
