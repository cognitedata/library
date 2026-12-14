import { afterEach, describe, expect, it, vi } from "vitest";

import { currentDeployment, findDeployment, setRuntimeProject } from "./deployment";
import { applyProjectOverrides } from "./project-overrides";

// deployment.ts reads deployments from app.json; the fixture stands in for it so these tests
// do not depend on the real projects listed there.
const { appJson } = vi.hoisted(() => ({
  appJson: {
    deployments: [
      { org: "acme", project: "acme-dev", baseUrl: "https://az-eastus-1.cognitedata.com" },
      { org: "acme", project: "acme-prod", baseUrl: "https://az-eastus-1.cognitedata.com" },
    ],
    dataModelSettings: {
      Asset: { space: "sp_enterprise_model", externalId: "Asset", version: "v1.0.0" },
      "Time Series": { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
    },
    agentConfig: {
      model: "azure/gpt-5.5",
      queryTool: {
        enterpriseDataModel: {
          space: "sp_enterprise_model",
          externalId: "enterprise_model",
          version: "v1.0.0",
        },
        extraViewExternalIds: ["Asset", "DocumentFile"],
      },
    },
    projectOverrides: {
      "acme-dev": {
        dataModelSettings: { Asset: { version: "v1.0.2" } },
        agentConfig: { queryTool: { enterpriseDataModel: { version: "v1.0.2" } } },
      },
    },
  },
}));

// A fixed app.json, so the tests don't depend on the customer config bundled with the app.
vi.mock("../../app.json", () => ({ default: appJson }));

describe("applyProjectOverrides", () => {
  it("applies the overrides for the given project and keeps everything else", () => {
    const merged = applyProjectOverrides(appJson, "acme-dev");

    expect(merged.dataModelSettings.Asset).toEqual({
      space: "sp_enterprise_model",
      externalId: "Asset",
      version: "v1.0.2",
    });
    expect(merged.dataModelSettings["Time Series"]).toEqual(
      appJson.dataModelSettings["Time Series"]
    );
    expect(merged.agentConfig.queryTool.enterpriseDataModel.version).toBe("v1.0.2");
    expect(merged.agentConfig.queryTool.extraViewExternalIds).toEqual(["Asset", "DocumentFile"]);
    expect(merged.agentConfig.model).toBe("azure/gpt-5.5");
  });

  it("returns the base settings for a project without overrides", () => {
    expect(applyProjectOverrides(appJson, "acme-prod").dataModelSettings.Asset.version).toBe(
      "v1.0.0"
    );
    expect(applyProjectOverrides(appJson, undefined).dataModelSettings.Asset.version).toBe(
      "v1.0.0"
    );
  });

  it("does not change the input", () => {
    applyProjectOverrides(appJson, "acme-dev");
    expect(appJson.dataModelSettings.Asset.version).toBe("v1.0.0");
  });

  it("replaces arrays instead of merging them", () => {
    const merged = applyProjectOverrides(
      { list: ["a", "b"], projectOverrides: { p: { list: ["c"] } } },
      "p"
    );
    expect(merged.list).toEqual(["c"]);
  });
});

describe("deployment lookup", () => {
  afterEach(() => setRuntimeProject(undefined));

  it("finds the deployment for the project the app runs in", () => {
    expect(findDeployment(appJson.deployments, "acme-prod")?.project).toBe("acme-prod");
  });

  it("uses the first deployment only while the project is not known yet", () => {
    expect(findDeployment(appJson.deployments, undefined)?.project).toBe("acme-dev");
    expect(findDeployment([], "acme-prod")).toBeUndefined();
  });

  it("has no deployment for a project app.json does not list", () => {
    expect(findDeployment(appJson.deployments, "other")).toBeUndefined();
  });

  it("currentDeployment follows setRuntimeProject", () => {
    setRuntimeProject("acme-prod");
    expect(currentDeployment()?.project).toBe("acme-prod");
    setRuntimeProject("acme-dev");
    expect(currentDeployment()?.project).toBe("acme-dev");
  });
});
