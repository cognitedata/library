import { installTestAppConfig } from "@/__mocks__/app-config";
import { beforeEach, describe, expect, it } from "vitest";
import { resolveBlueprintAgentId } from "./resolveBlueprintAgentId";

describe("resolveBlueprintAgentId", () => {
  beforeEach(() => {
    installTestAppConfig();
  });

  it("returns the trimmed agent.externalId from the config node", () => {
    installTestAppConfig({
      agent: {
        externalId: "  custom-agent  ",
        name: "Custom Agent",
        description: "",
        model: "azure/gpt-5.5",
        runtimeVersion: "2.0.0",
        queryTool: {
          name: "Query",
          description: "",
          extraViewExternalIds: [],
          additionalInstanceSpaces: [],
        },
      },
    });
    expect(resolveBlueprintAgentId()).toBe("custom-agent");
  });

  it("returns empty string when agent.externalId is blank on the config node", () => {
    installTestAppConfig({
      agent: {
        externalId: "   ",
        name: "Custom Agent",
        description: "",
        model: "azure/gpt-5.5",
        runtimeVersion: "2.0.0",
        queryTool: {
          name: "Query",
          description: "",
          extraViewExternalIds: [],
          additionalInstanceSpaces: [],
        },
      },
    });
    expect(resolveBlueprintAgentId()).toBe("");
  });

  it("uses explicit application.agentExternalId when provided", () => {
    expect(resolveBlueprintAgentId({ agentExternalId: " explicit-agent " })).toBe("explicit-agent");
  });
});
