import { describe, expect, it } from "vitest";
import agentYaml from "../../agents/blueprint-agent.Agent.yaml?raw";
import appJsonRaw from "../../app.json?raw";
import groupYaml from "../../auth/blueprint.Group.yaml?raw";
import spaceYaml from "../../data_modeling/sp_blueprint_datamodel.space.yaml?raw";
import defaultConfigYaml from "../../default.config.yaml?raw";

interface BlueprintAppJson {
  application: {
    agentExternalId: string;
  };
  accessControl: {
    editorGroupIds: string[];
    superuserGroupIds: string[];
  };
}

function readConfigValue(yamlText: string, key: string): string | undefined {
  const match = new RegExp(`^${key}:\\s*["']?([^"'\\n#]+?)["']?\\s*$`, "m").exec(yamlText);
  return match?.[1]?.trim();
}

describe("blueprint toolkit drift", () => {
  const appJson = JSON.parse(appJsonRaw) as BlueprintAppJson;

  it("keeps app.json accessControl group ids aligned with default.config.yaml and auth YAML", () => {
    const editorsGroup = readConfigValue(defaultConfigYaml, "blueprint_editors_group");
    const superusersGroup = readConfigValue(defaultConfigYaml, "blueprint_superusers_group");

    expect(editorsGroup).toBeDefined();
    expect(superusersGroup).toBeDefined();
    expect(appJson.accessControl.editorGroupIds).toContain(editorsGroup);
    expect(appJson.accessControl.superuserGroupIds).toContain(superusersGroup);

    expect(groupYaml).toContain("{{ blueprint_editors_group }}");
    expect(groupYaml).toContain("{{ blueprint_superusers_group }}");
  });

  it("keeps app.json application.agentExternalId aligned with default.config.yaml and agent YAML", () => {
    const agentExternalId = readConfigValue(defaultConfigYaml, "blueprint_agent_external_id");

    expect(agentExternalId).toBe(appJson.application.agentExternalId);
    expect(agentYaml).toContain("externalId: '{{ blueprint_agent_external_id }}'");
  });

  it("keeps the data-model space aligned between default.config.yaml and space YAML", () => {
    const blueprintSpace = readConfigValue(defaultConfigYaml, "blueprint_space");

    expect(blueprintSpace).toBe("sp_blueprint_datamodel");
    expect(spaceYaml).toContain(`space: ${blueprintSpace}`);
  });
});
