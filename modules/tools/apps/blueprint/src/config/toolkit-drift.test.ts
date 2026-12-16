import { describe, expect, it } from "vitest";
import agentYaml from "../../agents/blueprint-agent.Agent.yaml?raw";
import groupYaml from "../../auth/blueprint.Group.yaml?raw";
import appDataModelYaml from "../../data_modeling/BlueprintAppDataModel.DataModel.yaml?raw";
import configContainerYaml from "../../data_modeling/BlueprintConfig.Container.yaml?raw";
import configDataModelYaml from "../../data_modeling/BlueprintConfig_SOL.DataModel.yaml?raw";
import configNodeYaml from "../../data_modeling/blueprint_config.Node.yaml?raw";
import configSchemaSpaceYaml from "../../data_modeling/dm_sol_blueprint_app.Space.yaml?raw";
import configInstanceSpaceYaml from "../../data_modeling/inst_blueprint_app_config.Space.yaml?raw";
import spaceYaml from "../../data_modeling/sp_blueprint_datamodel.Space.yaml?raw";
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

const rawViewFiles = import.meta.glob<string>("/data_modeling/views/*.yaml", {
  query: "?raw",
  import: "default",
  eager: true,
});

function readTopLevelView(yamlText: string): {
  externalId: string | undefined;
  version: string | undefined;
  space: string | undefined;
} {
  const field = (name: string) => yamlText.match(new RegExp(`^${name}:\\s*(\\S+)\\s*$`, "m"))?.[1];
  return { externalId: field("externalId"), version: field("version"), space: field("space") };
}

function viewFile(name: string) {
  const key = `/data_modeling/views/${name}`;
  const text = rawViewFiles[key];
  if (!text) throw new Error(`Missing view file: ${key}`);
  return readTopLevelView(text);
}

function dataModelViews(): Map<string, string> {
  const views = new Map<string, string>();
  const entry =
    /-\s+type:\s*view\s*\r?\n\s+externalId:\s*(\S+)\s*\r?\n\s+space:\s*(\S+)\s*\r?\n\s+version:\s*(\S+)/g;
  for (const match of appDataModelYaml.matchAll(entry)) {
    views.set(`${match[2]}/${match[1]}`, match[3]);
  }
  return views;
}

const OLDER_VIEW_FILES = new Set(["BlueprintComment.View.yaml", "AppSettings.View.yaml"]);

describe("blueprint toolkit view versions", () => {
  it("BlueprintComment.View.yaml stays version v3", () => {
    expect(viewFile("BlueprintComment.View.yaml")).toEqual({
      externalId: "BlueprintComment",
      version: "v3",
      space: "sp_blueprint_datamodel",
    });
  });

  it("BlueprintComment.v4.View.yaml is version v4", () => {
    expect(viewFile("BlueprintComment.v4.View.yaml")).toEqual({
      externalId: "BlueprintComment",
      version: "v4",
      space: "sp_blueprint_datamodel",
    });
  });

  it("AppSettings.View.yaml stays version v2", () => {
    expect(viewFile("AppSettings.View.yaml")).toEqual({
      externalId: "AppSettings",
      version: "v2",
      space: "sp_blueprint_datamodel",
    });
  });

  it("AppSettings.v3.View.yaml is version v3", () => {
    expect(viewFile("AppSettings.v3.View.yaml")).toEqual({
      externalId: "AppSettings",
      version: "v3",
      space: "sp_blueprint_datamodel",
    });
  });

  it("the data model is v10 and lists AppSettings v3, BlueprintComment v4 and BlueprintSheetCopy", () => {
    expect(appDataModelYaml).toMatch(/^version:\s*v10\s*$/m);
    const views = dataModelViews();
    expect(views.get("sp_blueprint_datamodel/AppSettings")).toBe("v3");
    expect(views.get("sp_blueprint_datamodel/BlueprintComment")).toBe("v4");
    expect(views.get("sp_blueprint_datamodel/BlueprintSheetCopy")).toBe("v1");
  });

  it("every custom view file is listed in the data model at its own version", () => {
    const views = dataModelViews();
    const listed = new Set<string>();
    for (const [filePath, text] of Object.entries(rawViewFiles)) {
      const name = filePath.split("/").pop() ?? filePath;
      const view = readTopLevelView(text);
      const key = `${view.space}/${view.externalId}`;
      if (OLDER_VIEW_FILES.has(name)) continue;
      listed.add(key);
      expect(views.get(key), `${name} is listed at ${views.get(key)}`).toBe(view.version);
    }
    expect(listed.size).toBeGreaterThan(10);
  });
});
