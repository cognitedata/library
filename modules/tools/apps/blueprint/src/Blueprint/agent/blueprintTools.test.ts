import { describe, expect, it } from "vitest";
import { BLUEPRINT_CREATE_RULE_TOOLS, BLUEPRINT_REPORT_TOOLS } from "./blueprintTools";

function toolNames(tools: Array<{ clientTool: { name: string } }>): string[] {
  return tools.map((t) => t.clientTool.name);
}

describe("blueprint agent tool surfaces", () => {
  it("BLUEPRINT_REPORT_TOOLS includes only report-safe tools", () => {
    const names = toolNames(BLUEPRINT_REPORT_TOOLS);
    expect(names).toEqual(["get_blueprint_report_data", "get_comment_threads"]);
    expect(names).not.toContain("get_rule_evaluation_summary");
    expect(names).not.toContain("get_asset_rule_status");
    expect(names).not.toContain("get_canvas_asset_groups");
  });

  it("BLUEPRINT_CREATE_RULE_TOOLS covers schema discovery and rule previews only", () => {
    expect(toolNames(BLUEPRINT_CREATE_RULE_TOOLS)).toEqual([
      "get_view_properties",
      "create_rule_group",
      "create_rule_bundle",
      "assign_rule_group_to_shapes",
      "update_rule",
      "get_blueprint_context",
    ]);
  });
});
