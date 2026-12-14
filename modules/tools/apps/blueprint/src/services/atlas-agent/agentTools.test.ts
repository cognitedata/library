import { describe, expect, it } from "vitest";
import { createClientTool } from "./agentTools";

describe("createClientTool", () => {
  it("builds a clientTool schema with required parameters", () => {
    const tool = createClientTool(
      "sample_tool",
      "Sample tool",
      {
        reason: { type: "string", description: "Why" },
      },
      ["reason"]
    );

    expect(tool).toEqual({
      type: "clientTool",
      clientTool: {
        name: "sample_tool",
        description: "Sample tool",
        parameters: {
          type: "object",
          properties: {
            reason: { type: "string", description: "Why" },
          },
          required: ["reason"],
        },
      },
    });
  });

  it("defaults to no required parameters", () => {
    expect(createClientTool("t", "d", {}).clientTool.parameters.required).toEqual([]);
  });
});
