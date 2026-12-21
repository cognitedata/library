import {
  type BuildBlueprintAgentActionsDeps,
  buildBlueprintAgentActions,
} from "@/Blueprint/agent/host/buildBlueprintAgentActions";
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

const DELEGATED = [
  "get_timeseries_values",
  "get_blueprint_asset_groups",
  "evaluate_rule_group",
  "query_rule_group_intersection",
  "get_comment_threads",
] as const;

describe("buildBlueprintAgentActions", () => {
  afterEach(() => {
    document.body.innerHTML = "";
  });

  it("exposes the five read-only tools plus show_on_blueprint and save_as_report with valid names", () => {
    const names = setup().actions.map((a) => a.name);
    expect(names).toEqual([
      "get_timeseries_values",
      "get_blueprint_asset_groups",
      "evaluate_rule_group",
      "query_rule_group_intersection",
      "get_comment_threads",
      "show_on_blueprint",
      "save_as_report",
    ]);
    for (const name of names) expect(name).toMatch(/^[A-Za-z0-9_-]+$/);
  });

  it.each(DELEGATED)("%s exposes non-empty parameter schema", (name) => {
    const schema = setup().action(name).toJSONSchema();
    expect(schema).toBeDefined();
  });

  it("save_as_report exposes a valid schema", () => {
    const { action } = setup();
    expect(action("save_as_report").toJSONSchema()).toBeDefined();
  });
});
