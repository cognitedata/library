import { describe, expect, it } from "vitest";
import { resolveBlueprintAgentId } from "./resolveBlueprintAgentId";

describe("resolveBlueprintAgentId", () => {
  it("returns blueprintAgentId when set", () => {
    expect(
      resolveBlueprintAgentId({
        blueprintAgentId: " blueprint-primary ",
        agentExternalId: "agent-1",
        defaultAgentIds: ["other"],
      })
    ).toBe("blueprint-primary");
  });

  it("returns agentExternalId when blueprintAgentId missing", () => {
    expect(
      resolveBlueprintAgentId({
        agentExternalId: " agent-1 ",
        defaultAgentIds: ["other"],
      })
    ).toBe("agent-1");
  });

  it("skips blank ids", () => {
    expect(
      resolveBlueprintAgentId({
        blueprintAgentId: "  ",
        agentExternalId: "",
        defaultAgentIds: [" legacy-agent "],
      })
    ).toBe("legacy-agent");
  });

  it("falls back to defaultAgentIds[0] when agentExternalId missing", () => {
    expect(resolveBlueprintAgentId({ defaultAgentIds: ["legacy-agent"] })).toBe("legacy-agent");
  });

  it("returns empty string when neither is set", () => {
    expect(resolveBlueprintAgentId({})).toBe("");
  });
});
