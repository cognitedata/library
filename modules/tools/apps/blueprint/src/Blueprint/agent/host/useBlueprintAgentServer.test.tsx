import { latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import { AgentAvailabilityContext } from "@/Blueprint/agent/agent-availability-context";
import { dispatchBlueprintClientTool } from "@/Blueprint/agent/blueprintToolHandlers";
import { resetBlueprintAgentServerQueue } from "@/Blueprint/agent/host/blueprintAgentServerQueue";
import {
  blueprintAgentResourceUri,
  blueprintAgentServerUri,
} from "@/Blueprint/agent/host/blueprintHostConstants";
import {
  type UseBlueprintAgentServerOptions,
  agentSummaryKey,
  useBlueprintAgentServer,
} from "@/Blueprint/agent/host/useBlueprintAgentServer";
import { activeBlueprintAtom } from "@/Blueprint/state";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { setRuntimeProject } from "@/config/deployment";
import { selectedShapesAtom } from "@/ornate/state";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createFakeHostAppApi } from "@/test-utils/hostAppApi";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { defaultTestAppConfigValue, renderWithProviders } from "@/test-utils/renderWithProviders";
import type { CustomAppAgentServerHandle, HostAppAPI } from "@cognite/app-sdk";
import { act, waitFor } from "@testing-library/react";
import Konva from "konva";
import { type ReactElement, type ReactNode, StrictMode, useRef } from "react";
import { useSetRecoilState } from "recoil";
import { afterEach, describe, expect, it, vi } from "vitest";

const host = vi.hoisted(() => ({ api: null as HostAppAPI | null }));

// The host connection lives in NavigationProvider; stubbed to inject a fake Fusion host API.
// One project in app.json that names the app its own way, whatever the real app.json lists.
vi.mock("../../../../app.json", async (importOriginal) => {
  const actual = await importOriginal<{ default: { projectOverrides?: object } }>();
  return {
    default: {
      ...actual.default,
      projectOverrides: {
        ...actual.default.projectOverrides,
        "acme-plant": { name: "Plant app", externalId: "plant-app", description: "Plant app" },
      },
    },
  };
});

vi.mock("@/contexts/NavigationContext", () => ({
  useHostAppApi: () => host.api,
}));

// Static tool helpers have no injection seam; stubbed to observe the dispatch context.
vi.mock("@/Blueprint/agent/blueprintToolHandlers", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/agent/blueprintToolHandlers")>();
  return { ...actual, dispatchBlueprintClientTool: vi.fn() };
});

const controls: {
  setBlueprint?: (blueprint: BlueprintDefinition) => void;
  setSelection?: (nodes: Konva.Node[]) => void;
  setEvaluation?: (rows: { shapeKey: string; output: []; errors: [] }[]) => void;
} = {};

function StateControls() {
  controls.setBlueprint = useSetRecoilState(activeBlueprintAtom);
  controls.setSelection = useSetRecoilState(selectedShapesAtom);
  controls.setEvaluation = useSetRecoilState(latestRuleEvaluationAtom);
  return null;
}

function Harness({
  blueprintExternalId,
  options,
  onRender,
}: {
  blueprintExternalId: string;
  options?: Partial<UseBlueprintAgentServerOptions>;
  onRender?: () => void;
}) {
  onRender?.();
  const ornateViewer = useRef(undefined);
  useBlueprintAgentServer({
    blueprintExternalId,
    ready: true,
    summaryKey: "",
    ornateViewer,
    getOpenCommentRootsByShapeId: () => new Map(),
    getCommentResourceLabel: () => "",
    requestSaveReport: () => {},
    ...options,
  });
  return null;
}

function Agent({ id = "blueprint-agent", children }: { id?: string; children: ReactNode }) {
  return (
    <AgentAvailabilityContext.Provider
      value={{ agentId: id, status: id ? "available" : "unavailable" }}
    >
      {children}
      <StateControls />
    </AgentAvailabilityContext.Provider>
  );
}

const client = createMockCogniteClient();

function mount(ui: ReactElement) {
  return renderWithProviders(ui, { mockClient: client });
}

function useHost(overrides: Partial<HostAppAPI> = {}): HostAppAPI {
  const api = createFakeHostAppApi(overrides);
  host.api = api;
  return api;
}

function lastHandle(api: HostAppAPI): CustomAppAgentServerHandle {
  const handle = vi.mocked(api.registerAgentServer).mock.calls.at(-1)?.[0];
  if (!handle) throw new Error("Nothing was registered");
  return handle;
}

/** Records host calls and holds the first registration until `releaseFirst` is called. */
function useHostWithSlowFirstRegistration() {
  const order: string[] = [];
  let releaseFirst: () => void = () => {};
  const first = new Promise<void>((resolve) => {
    releaseFirst = resolve;
  });
  const api = useHost({
    registerAgentServer: vi.fn(async () => {
      order.push("register");
      if (order.filter((op) => op === "register").length === 1) await first;
    }),
    unregisterAgentServer: vi.fn(async () => {
      order.push("unregister");
    }),
  });
  return { api, order, releaseFirst: () => releaseFirst() };
}

const notAborted = () => ({ abortSignal: new AbortController().signal });

async function readSummary(api: HostAppAPI) {
  const [part] = await lastHandle(api).readResource(blueprintAgentResourceUri());
  return part.type === "json" ? part.data : undefined;
}

describe("useBlueprintAgentServer", () => {
  afterEach(() => {
    resetBlueprintAgentServerQueue();
    host.api = null;
    setRuntimeProject(undefined);
    vi.clearAllMocks();
  });

  it("names the server after the app's id in the project it runs in, and unregisters that name", async () => {
    setRuntimeProject("acme-plant");
    const api = useHost();
    const { unmount } = mount(
      <Agent>
        <Harness blueprintExternalId="bp-1" />
      </Agent>
    );
    await waitFor(() => expect(api.registerAgentServer).toHaveBeenCalledTimes(1));
    await expect(lastHandle(api).getUri()).resolves.toBe("plant-app://blueprint");
    expect((await lastHandle(api).getResourcesMetadata()).map((r) => r.uri)).toEqual([
      "plant-app://blueprint/summary",
    ]);
    unmount();
    await waitFor(() =>
      expect(api.unregisterAgentServer).toHaveBeenLastCalledWith("plant-app://blueprint")
    );
  });

  it("is blueprint:// on a project without its own app name", async () => {
    setRuntimeProject("another-project");
    const api = useHost();
    mount(
      <Agent>
        <Harness blueprintExternalId="bp-1" />
      </Agent>
    );
    await waitFor(() => expect(api.registerAgentServer).toHaveBeenCalledTimes(1));
    await expect(lastHandle(api).getUri()).resolves.toBe("blueprint://blueprint");
  });

  it("registers the blueprint server with its actions and summary resource", async () => {
    const api = useHost();

    mount(
      <Agent>
        <Harness blueprintExternalId="bp-1" />
      </Agent>
    );

    await waitFor(() => expect(api.registerAgentServer).toHaveBeenCalledTimes(1));
    const handle = lastHandle(api);
    await expect(handle.getUri()).resolves.toBe(blueprintAgentServerUri());
    expect((await handle.getActionsMetadata()).map((action) => action.identifier)).toEqual([
      "get_timeseries_values",
      "get_blueprint_asset_groups",
      "evaluate_rule_group",
      "query_rule_group_intersection",
      "get_comment_threads",
      "show_on_blueprint",
      "save_as_report",
    ]);
    expect((await handle.getResourcesMetadata()).map((resource) => resource.uri)).toEqual([
      blueprintAgentResourceUri(),
    ]);
  });

  it("stays unregistered without the agent or before the blueprint id is known", async () => {
    const api = useHost();

    mount(
      <>
        <Agent id="">
          <Harness blueprintExternalId="bp-1" />
        </Agent>
        <Agent>
          <Harness blueprintExternalId="" />
        </Agent>
      </>
    );
    await act(async () => {});

    expect(api.registerAgentServer).not.toHaveBeenCalled();
  });

  it("registers nothing outside Fusion", async () => {
    host.api = null;
    const { unmount } = mount(
      <Agent>
        <Harness blueprintExternalId="bp-1" />
      </Agent>
    );
    await act(async () => {});

    expect(() => unmount()).not.toThrow();
  });

  it("registers once the agent becomes available", async () => {
    const api = useHost();
    const { rerender } = mount(
      <Agent id="">
        <Harness blueprintExternalId="bp-1" />
      </Agent>
    );
    await act(async () => {});
    expect(api.registerAgentServer).not.toHaveBeenCalled();

    rerender(
      <Agent>
        <Harness blueprintExternalId="bp-1" />
      </Agent>
    );

    await waitFor(() => expect(api.registerAgentServer).toHaveBeenCalledTimes(1));
  });

  it("registers only once the blueprint has loaded, and again when its summary changes", async () => {
    // Fusion keeps the summary it read at registration: registering during the load left Atlas
    // answering "no blueprint is loaded" for the whole session.
    const api = useHost();
    const { rerender } = mount(
      <Agent>
        <Harness blueprintExternalId="bp-1" options={{ ready: false, summaryKey: "a" }} />
      </Agent>
    );
    await act(async () => {});
    expect(api.registerAgentServer).not.toHaveBeenCalled();

    rerender(
      <Agent>
        <Harness blueprintExternalId="bp-1" options={{ ready: true, summaryKey: "a" }} />
      </Agent>
    );
    await waitFor(() => expect(api.registerAgentServer).toHaveBeenCalledTimes(1));

    rerender(
      <Agent>
        <Harness blueprintExternalId="bp-1" options={{ ready: true, summaryKey: "b" }} />
      </Agent>
    );
    await waitFor(() => expect(api.registerAgentServer).toHaveBeenCalledTimes(2));
  });

  it("keys the summary on the blueprint name and rule groups", () => {
    const base = { name: "Plant", ruleGroups: [{ id: "g1", name: "Safety" }] } as never;
    expect(agentSummaryKey(undefined)).toBe("");
    expect(agentSummaryKey(base)).toBe(agentSummaryKey({ ...(base as object) } as never));
    expect(agentSummaryKey({ ...(base as object), name: "Other" } as never)).not.toBe(
      agentSummaryKey(base)
    );
  });

  it("holds later host calls until a pending registration finishes", async () => {
    const { api, order, releaseFirst } = useHostWithSlowFirstRegistration();
    const { rerender, unmount } = mount(
      <Agent>
        <Harness blueprintExternalId="bp-1" />
      </Agent>
    );
    await waitFor(() => expect(order).toEqual(["register"]));

    rerender(
      <Agent>
        <Harness blueprintExternalId="bp-2" />
      </Agent>
    );
    unmount();
    await act(async () => {});
    expect(order).toEqual(["register"]);
    expect(api.unregisterAgentServer).not.toHaveBeenCalled();

    releaseFirst();

    await waitFor(() =>
      expect(order).toEqual(["register", "unregister", "register", "unregister"])
    );
  });

  it("ends registered after a StrictMode double mount", async () => {
    const { api, order, releaseFirst } = useHostWithSlowFirstRegistration();

    mount(
      <StrictMode>
        <Agent>
          <Harness blueprintExternalId="bp-1" />
        </Agent>
      </StrictMode>
    );
    await waitFor(() => expect(order).toEqual(["register"]));
    expect(api.unregisterAgentServer).not.toHaveBeenCalled();

    releaseFirst();

    await waitFor(() => expect(order).toEqual(["register", "unregister", "register"]));
    await expect(lastHandle(api).getUri()).resolves.toBe(blueprintAgentServerUri());
  });

  it("ends with the last blueprint registered after a fast switch, and unregistered after unmount", async () => {
    const { api, order, releaseFirst } = useHostWithSlowFirstRegistration();
    const { rerender, unmount } = mount(
      <Agent>
        <Harness blueprintExternalId="bp-1" />
      </Agent>
    );
    await waitFor(() => expect(order).toEqual(["register"]));

    rerender(
      <Agent>
        <Harness blueprintExternalId="bp-2" />
      </Agent>
    );
    releaseFirst();
    await waitFor(() => expect(order).toEqual(["register", "unregister", "register"]));
    expect(api.registerAgentServer).toHaveBeenCalledTimes(2);

    unmount();
    await waitFor(() =>
      expect(order).toEqual(["register", "unregister", "register", "unregister"])
    );
    expect(api.unregisterAgentServer).toHaveBeenLastCalledWith(blueprintAgentServerUri());
  });

  it("reads the latest blueprint state on demand without re-registering or re-rendering", async () => {
    const api = useHost();
    const onRender = vi.fn();
    mount(
      <Agent>
        <Harness blueprintExternalId="bp-1" onRender={onRender} />
      </Agent>
    );
    await waitFor(() => expect(api.registerAgentServer).toHaveBeenCalledTimes(1));
    const rendersAfterMount = onRender.mock.calls.length;

    act(() => {
      controls.setBlueprint?.(makeBlueprintDefinition({ name: "Plant A" }));
      controls.setSelection?.([new Konva.Rect({ id: "pump" })]);
    });

    expect(await readSummary(api)).toMatchObject({
      blueprintExternalId: "bp-1",
      blueprintName: "Plant A",
      selection: { count: 1 },
    });
    expect(onRender).toHaveBeenCalledTimes(rendersAfterMount);
    expect(api.registerAgentServer).toHaveBeenCalledTimes(1);
  });

  it("dispatches tools with the open blueprint, client and the page's comment context", async () => {
    const api = useHost();
    vi.mocked(dispatchBlueprintClientTool).mockResolvedValue({ ok: true, text: "threads" });
    const comments = () => new Map();
    const label = (shapeId: string) => `Label ${shapeId}`;
    const blueprint = makeBlueprintDefinition({ name: "Plant A" });
    const evaluation: { shapeKey: string; output: []; errors: [] }[] = [
      { shapeKey: "pump", output: [], errors: [] },
    ];
    mount(
      <Agent>
        <Harness
          blueprintExternalId="bp-1"
          options={{ getOpenCommentRootsByShapeId: comments, getCommentResourceLabel: label }}
        />
      </Agent>
    );
    await waitFor(() => expect(api.registerAgentServer).toHaveBeenCalledTimes(1));
    act(() => {
      controls.setBlueprint?.(blueprint);
      controls.setEvaluation?.(evaluation);
    });

    const result = await lastHandle(api).invokeAction(
      "get_comment_threads",
      { assetName: "E-303" },
      notAborted()
    );

    expect(result.content).toEqual([{ type: "text", text: "threads" }]);
    const [toolName, args, context] = vi.mocked(dispatchBlueprintClientTool).mock.calls[0];
    expect(toolName).toBe("get_comment_threads");
    expect(args).toEqual({ assetName: "E-303" });
    expect(context).toMatchObject({
      blueprint,
      evaluation,
      appDmConfig: defaultTestAppConfigValue.config,
      sdk: client,
      getOpenCommentRootsByShapeId: comments,
      getCommentResourceLabel: label,
    });
    expect(context.getLiveOrnateExport?.()).toBeUndefined();
    expect(context.reportDisplayNameCache).toBeUndefined();
  });

  it("opens the save dialog through the page's latest callback", async () => {
    const api = useHost();
    const first = vi.fn();
    const latest = vi.fn();
    const { rerender } = mount(
      <Agent>
        <Harness blueprintExternalId="bp-1" options={{ requestSaveReport: first }} />
      </Agent>
    );
    await waitFor(() => expect(api.registerAgentServer).toHaveBeenCalledTimes(1));
    rerender(
      <Agent>
        <Harness blueprintExternalId="bp-1" options={{ requestSaveReport: latest }} />
      </Agent>
    );

    await lastHandle(api).invokeAction(
      "save_as_report",
      { title: "Q1 review", markdown: "# Q1" },
      notAborted()
    );

    expect(first).not.toHaveBeenCalled();
    expect(latest).toHaveBeenCalledWith({ title: "Q1 review", markdown: "# Q1" });
    expect(api.registerAgentServer).toHaveBeenCalledTimes(1);
  });
});
