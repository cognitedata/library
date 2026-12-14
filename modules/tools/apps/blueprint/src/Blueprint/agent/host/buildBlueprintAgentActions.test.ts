import {
  evaluateRuleGroupTool,
  getCanvasAssetGroupsTool,
  getCommentThreadsTool,
  getTimeseriesValuesTool,
  queryRuleGroupIntersectionTool,
} from "@/Blueprint/agent/blueprintTools";
import { isAbortError } from "@/Blueprint/agent/host/agentActionResult";
import {
  type BuildBlueprintAgentActionsDeps,
  buildBlueprintAgentActions,
} from "@/Blueprint/agent/host/buildBlueprintAgentActions";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";
import type { ClientTool } from "@/services/atlas-agent/agentTools";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { afterEach, describe, expect, it, vi } from "vitest";

function setup(overrides: Partial<BuildBlueprintAgentActionsDeps> = {}) {
  const dispatchClientTool = vi
    .fn<BuildBlueprintAgentActionsDeps["dispatchClientTool"]>()
    .mockResolvedValue({ ok: true, text: "tool output" });
  const requestSaveReport = vi.fn<BuildBlueprintAgentActionsDeps["requestSaveReport"]>();
  const actions = buildBlueprintAgentActions({
    dispatchClientTool,
    getOrnateViewer: () => null,
    requestSaveReport,
    ...overrides,
  });
  const action = (name: string) => {
    const found = actions.find((a) => a.name === name);
    if (!found) throw new Error(`Missing action ${name}`);
    return found;
  };
  return { actions, action, dispatchClientTool, requestSaveReport };
}

const notAborted = () => ({ abortSignal: new AbortController().signal });

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** Types, nesting, enums and required keys only: what the agent must send. */
function structureOf(schema: unknown): unknown {
  if (!isRecord(schema)) return schema;
  const out: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(schema)) {
    if (key === "description" || key === "additionalProperties" || key === "required") continue;
    if (key === "properties" && isRecord(value)) {
      out.properties = Object.fromEntries(
        Object.entries(value).map(([name, child]) => [name, structureOf(child)])
      );
    } else if (key === "items") {
      out.items = structureOf(value);
    } else {
      out[key] = value;
    }
  }
  if (schema.type === "object") {
    out.required = Array.isArray(schema.required) ? [...schema.required].sort() : [];
  }
  return out;
}

function collectDescriptions(schema: unknown, path = "", out: [string, unknown][] = []) {
  if (!isRecord(schema) || !isRecord(schema.properties)) return out;
  for (const [name, child] of Object.entries(schema.properties)) {
    const childPath = `${path}${name}`;
    out.push([childPath, isRecord(child) ? child.description : undefined]);
    collectDescriptions(child, `${childPath}.`, out);
    if (isRecord(child) && isRecord(child.items)) {
      collectDescriptions(child.items, `${childPath}[].`, out);
    }
  }
  return out;
}

const DELEGATED: Array<[string, ClientTool]> = [
  ["get_timeseries_values", getTimeseriesValuesTool],
  ["get_blueprint_asset_groups", getCanvasAssetGroupsTool],
  ["evaluate_rule_group", evaluateRuleGroupTool],
  ["query_rule_group_intersection", queryRuleGroupIntersectionTool],
  ["get_comment_threads", getCommentThreadsTool],
];

describe("buildBlueprintAgentActions", () => {
  afterEach(() => {
    document.body.innerHTML = "";
  });

  it("exposes the five read-only tools plus show_on_blueprint and save_as_report", () => {
    expect(setup().actions.map((a) => a.name)).toEqual([
      "get_timeseries_values",
      "get_blueprint_asset_groups",
      "evaluate_rule_group",
      "query_rule_group_intersection",
      "get_comment_threads",
      "show_on_blueprint",
      "save_as_report",
    ]);
  });

  it("names every action the way agent runtimes accept (letters, digits, _ and - only)", () => {
    // Runtime 2.0.0 rejected the whole chat when a name held "<app-id>://".
    for (const { name } of setup().actions) expect(name).toMatch(/^[A-Za-z0-9_-]+$/);
  });

  it.each(DELEGATED)("%s takes the same arguments as the in-app tool", (name, tool) => {
    const schema = setup().action(name).toJSONSchema();

    expect(Object.keys(tool.clientTool.parameters.properties).length).toBeGreaterThan(0);
    expect(structureOf(schema)).toEqual(structureOf(tool.clientTool.parameters));
  });

  it("documents every parameter for the agent", () => {
    const documented = setup().actions.flatMap((action) =>
      collectDescriptions(action.toJSONSchema())
    );

    expect(documented.map(([path]) => path)).toEqual(
      expect.arrayContaining(["nameFilter", "conditions[].resolvedValueFilter.gt", "markdown"])
    );
    for (const [path, description] of documented) {
      expect(typeof description === "string" && description.length > 0, path).toBe(true);
    }
  });

  it("says blueprint, never canvas, in agent-facing names and descriptions", () => {
    for (const action of setup().actions) {
      const texts = [
        action.name,
        action.description,
        ...collectDescriptions(action.toJSONSchema()).map(([, description]) => String(description)),
      ];
      for (const text of texts) expect(text).not.toMatch(/canvas/i);
    }
  });

  it.each([
    ["get_timeseries_values", "get_timeseries_values", { nameFilter: ".OP", lookbackHours: 336 }],
    ["get_blueprint_asset_groups", "get_canvas_asset_groups", { pattern: "E-303" }],
    ["evaluate_rule_group", "evaluate_rule_group", { ruleGroupName: "Safety", topN: 5 }],
    [
      "query_rule_group_intersection",
      "query_rule_group_intersection",
      { conditions: [{ ruleGroupName: "Pressure", resolvedValueFilter: { gt: 500 } }] },
    ],
    ["get_comment_threads", "get_comment_threads", { assetName: "E-303A" }],
  ])("%s dispatches %s with the validated arguments", async (name, toolName, args) => {
    const { action, dispatchClientTool } = setup();

    const result = await action(name).invoke(args, notAborted());

    expect(dispatchClientTool).toHaveBeenCalledWith(toolName, args);
    expect(result).toEqual({ content: [{ type: "text", text: "tool output" }] });
  });

  it("returns tool failures, thrown errors and missing tools as readable errors", async () => {
    const dispatchClientTool = vi
      .fn<BuildBlueprintAgentActionsDeps["dispatchClientTool"]>()
      .mockResolvedValueOnce({ ok: false, text: "Unknown rule group" })
      .mockRejectedValueOnce(new Error("network down"))
      .mockResolvedValueOnce(null);
    const { action } = setup({ dispatchClientTool });
    const evaluate = action("evaluate_rule_group");
    const args = { ruleGroupName: "Safety" };

    const texts = [];
    for (let i = 0; i < 3; i += 1) {
      const result = await evaluate.invoke(args, notAborted());
      texts.push(result.content[0]);
    }

    expect(texts).toEqual([
      { type: "text", text: "Error: Unknown rule group" },
      { type: "text", text: "Error: network down" },
      { type: "text", text: "Error: This action is not available on the open blueprint." },
    ]);
  });

  it("explains invalid arguments instead of dispatching", async () => {
    const { action, dispatchClientTool } = setup();

    const result = await action("evaluate_rule_group").invoke({ topN: "five" }, notAborted());

    expect(dispatchClientTool).not.toHaveBeenCalled();
    const [part] = result.content;
    expect(part.type === "text" && part.text).toMatch(
      /^Error: Invalid arguments for evaluate_rule_group\.\n[\s\S]*ruleGroupName[\s\S]*topN/
    );
  });

  it("does not run when the call is already cancelled", async () => {
    const { action, dispatchClientTool } = setup();
    const controller = new AbortController();
    controller.abort();

    const error = await action("get_comment_threads")
      .invoke({}, { abortSignal: Promise.resolve(controller.signal) })
      .catch((e: unknown) => e);

    expect(isAbortError(error)).toBe(true);
    expect(dispatchClientTool).not.toHaveBeenCalled();
  });

  it("drops the result when the call is cancelled while the tool runs", async () => {
    const controller = new AbortController();
    const { action } = setup({
      dispatchClientTool: async () => {
        controller.abort();
        return { ok: true, text: "late" };
      },
    });

    const error = await action("get_comment_threads")
      .invoke({}, { abortSignal: controller.signal })
      .catch((e: unknown) => e);

    expect(isAbortError(error)).toBe(true);
  });

  it("show_on_blueprint reports a blueprint that is still loading", async () => {
    const result = await setup()
      .action("show_on_blueprint")
      .invoke({ externalId: "asset-1" }, notAborted());

    expect(result.content).toEqual([
      { type: "text", text: "Error: The blueprint is still loading. Try again in a moment." },
    ]);
  });

  it("show_on_blueprint selects and zooms to the linked shape", async () => {
    mountOrnateContainer("show-on-blueprint-host");
    const ornate = new CogniteOrnate({ container: "#show-on-blueprint-host" });
    ornate.addShape([
      new Rect({ id: "pump", x: 0, y: 0, width: 10, height: 10, coreAssetExternalId: "asset-1" }),
      new Rect({
        id: "gauge",
        x: 40,
        y: 0,
        width: 10,
        height: 10,
        coreTimeseriesExternalId: "ts-1",
      }),
    ]);
    const zoomToID = vi.spyOn(ornate, "zoomToID");
    const { action } = setup({ getOrnateViewer: () => ornate });
    const show = action("show_on_blueprint");

    const found = await show.invoke({ externalId: " asset-1 " }, notAborted());
    const wrongKind = await show.invoke(
      { externalId: "asset-1", kind: "timeseries" },
      notAborted()
    );
    const missing = await show.invoke({ externalId: "missing" }, notAborted());

    expect(found.content).toEqual([
      { type: "text", text: 'Selected and zoomed to the shape linked to "asset-1".' },
    ]);
    expect(zoomToID).toHaveBeenCalledWith("pump", { scale: 0.75 });
    expect(ornate.transformer.nodes().map((node) => node.id())).toEqual(["pump"]);
    expect(wrongKind.content).toEqual([
      { type: "text", text: 'No shape on the open blueprint is linked to "asset-1".' },
    ]);
    expect(missing.content).toEqual([
      { type: "text", text: 'No shape on the open blueprint is linked to "missing".' },
    ]);
    ornate.destroy();
  });

  it("show_on_blueprint also finds a shape by its linked asset's name", async () => {
    // The agent passed the tag ("E-401A") rather than the asset's externalId.
    mountOrnateContainer("show-on-blueprint-name-host");
    const ornate = new CogniteOrnate({ container: "#show-on-blueprint-name-host" });
    ornate.addShape([
      new Rect({
        id: "exchanger",
        x: 0,
        y: 0,
        width: 10,
        height: 10,
        coreAssetExternalId: "asset_edpv1_3362149",
        coreAssetName: "E-401A",
      }),
    ]);
    const zoomToID = vi.spyOn(ornate, "zoomToID");
    const show = setup({ getOrnateViewer: () => ornate }).action("show_on_blueprint");

    const found = await show.invoke({ externalId: "e-401a", kind: "asset" }, notAborted());

    expect(found.content).toEqual([
      { type: "text", text: 'Selected and zoomed to the shape linked to "e-401a".' },
    ]);
    expect(zoomToID).toHaveBeenCalledWith("exchanger", { scale: 0.75 });
    ornate.destroy();
  });

  it("save_as_report only opens the save dialog with the report", async () => {
    const { action, requestSaveReport } = setup();

    const result = await action("save_as_report").invoke(
      { title: "  Q1 risk review ", markdown: "# Report" },
      notAborted()
    );

    expect(requestSaveReport).toHaveBeenCalledWith({
      title: "Q1 risk review",
      markdown: "# Report",
    });
    expect(result.content).toEqual([
      {
        type: "text",
        text: "Opened the Save report dialog. The report is saved only when the user clicks Save.",
      },
    ]);
  });

  it("save_as_report rejects a blank title", async () => {
    const { action, requestSaveReport } = setup();

    const result = await action("save_as_report").invoke(
      { title: "   ", markdown: "# Report" },
      notAborted()
    );

    expect(requestSaveReport).not.toHaveBeenCalled();
    expect(result.content[0]).toMatchObject({ type: "text" });
    expect(JSON.stringify(result.content)).toContain("Invalid arguments");
  });
});
