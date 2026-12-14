#!/usr/bin/env node
import assert from "node:assert/strict";
import { test } from "node:test";
import { readAppJson } from "./deploy-utils.mjs";
import { applyProjectOverrides } from "./project-overrides.mjs";

const base = {
  agentConfig: {
    model: "azure/gpt-5.5",
    queryTool: {
      enterpriseDataModel: { space: "sp", externalId: "enterprise_model", version: "v1.0.0" },
      extraViewExternalIds: ["Asset"],
    },
  },
  projectOverrides: {
    dev: { agentConfig: { queryTool: { enterpriseDataModel: { version: "v1.0.2" } } } },
  },
};

test("applyProjectOverrides merges the project's values over the base", () => {
  const merged = applyProjectOverrides(base, "dev");
  assert.equal(merged.agentConfig.queryTool.enterpriseDataModel.version, "v1.0.2");
  assert.equal(merged.agentConfig.queryTool.enterpriseDataModel.externalId, "enterprise_model");
  assert.deepEqual(merged.agentConfig.queryTool.extraViewExternalIds, ["Asset"]);
  assert.equal(base.agentConfig.queryTool.enterpriseDataModel.version, "v1.0.0");
});

test("applyProjectOverrides returns the input for a project without overrides", () => {
  assert.equal(applyProjectOverrides(base, "prod"), base);
  assert.equal(applyProjectOverrides(base, undefined), base);
});

test("app.json: every override names a project in deployments[]", () => {
  const appJson = readAppJson();
  const projects = new Set(appJson.deployments.map((entry) => entry.project));
  for (const project of Object.keys(appJson.projectOverrides ?? {})) {
    assert.ok(projects.has(project), `projectOverrides.${project} has no deployment`);
  }
});
