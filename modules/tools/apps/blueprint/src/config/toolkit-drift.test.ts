import { describe, expect, it } from "vitest";
import agentYaml from "../../agents/blueprint-agent.Agent.yaml?raw";
import groupYaml from "../../auth/blueprint.Group.yaml?raw";
import configContainerYaml from "../../data_modeling/BlueprintConfig.Container.yaml?raw";
import configDataModelYaml from "../../data_modeling/BlueprintConfig_SOL.DataModel.yaml?raw";
import configNodeYaml from "../../data_modeling/blueprint_config.Node.yaml?raw";
import configSchemaSpaceYaml from "../../data_modeling/dm_sol_blueprint_app.Space.yaml?raw";
import configInstanceSpaceYaml from "../../data_modeling/inst_blueprint_app_config.Space.yaml?raw";
import spaceYaml from "../../data_modeling/sp_blueprint_datamodel.space.yaml?raw";
import defaultConfigYaml from "../../default.config.yaml?raw";
import fixture from "../__mocks__/app-config.fixture.json";
import { BLUEPRINT_CONFIG_LOCATION, DATA_MODEL_VIEW_KEYS, loadAppConfig } from "../app-config";
import { BLUEPRINT_SPACE } from "../utils/cdf/blueprint-views";

function readConfigValue(yamlText: string, key: string): string | undefined {
  const match = new RegExp(`^${key}:\\s*["']?([^"'\\n#]*?)["']?\\s*$`, "m").exec(yamlText);
  return match?.[1]?.trim();
}

describe("blueprint toolkit drift", () => {
  it("keeps config-location.ts aligned with the config space, data model, and node YAML", () => {
    expect(configSchemaSpaceYaml).toContain(`space: ${BLUEPRINT_CONFIG_LOCATION.schemaSpace}`);
    expect(configInstanceSpaceYaml).toContain(`space: ${BLUEPRINT_CONFIG_LOCATION.instanceSpace}`);
    expect(configContainerYaml).toContain(
      `externalId: ${BLUEPRINT_CONFIG_LOCATION.viewExternalId}`
    );
    expect(configDataModelYaml).toContain(
      `externalId: ${BLUEPRINT_CONFIG_LOCATION.dataModelExternalId}`
    );
    expect(configNodeYaml).toContain(`space: ${BLUEPRINT_CONFIG_LOCATION.instanceSpace}`);
    expect(configNodeYaml).toContain(`externalId: ${BLUEPRINT_CONFIG_LOCATION.nodeExternalId}`);
  });

  it("keeps the shipped fixture valid and aligned with types.ts view keys", () => {
    const parsed = loadAppConfig(structuredClone(fixture));
    expect(Object.keys(parsed.dataModel.views).sort()).toEqual([...DATA_MODEL_VIEW_KEYS].sort());
  });

  it("keeps default.config.yaml, auth YAML, and fixture accessControl aligned", () => {
    const editorsGroup = readConfigValue(defaultConfigYaml, "blueprint_editors_group");
    const superusersGroup = readConfigValue(defaultConfigYaml, "blueprint_superusers_group");

    expect(editorsGroup).toBeDefined();
    expect(superusersGroup).toBeDefined();
    expect(fixture.accessControl.editorGroupIds).toContain(editorsGroup);
    expect(fixture.accessControl.superuserGroupIds).toContain(superusersGroup);

    expect(groupYaml).toContain("{{ blueprint_editors_group }}");
    expect(groupYaml).toContain("{{ blueprint_superusers_group }}");
    expect(groupYaml).toContain(BLUEPRINT_CONFIG_LOCATION.schemaSpace);
    expect(groupYaml).toContain(BLUEPRINT_CONFIG_LOCATION.instanceSpace);
  });

  it("keeps default.config.yaml, agent YAML, and fixture agent.externalId aligned", () => {
    const agentExternalId = readConfigValue(defaultConfigYaml, "blueprint_agent_external_id");

    expect(agentExternalId).toBe(fixture.agent.externalId);
    expect(agentYaml).toContain("externalId: '{{ blueprint_agent_external_id }}'");
  });

  it("keeps own-schema BLUEPRINT_SPACE aligned with default.config.yaml and space YAML", () => {
    const blueprintSpace = readConfigValue(defaultConfigYaml, "blueprint_space");

    expect(blueprintSpace).toBe(BLUEPRINT_SPACE);
    expect(spaceYaml).toContain(`space: ${BLUEPRINT_SPACE}`);
  });
});
