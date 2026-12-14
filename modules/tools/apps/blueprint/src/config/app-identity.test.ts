import { describe, expect, it, vi } from "vitest";

import appJson from "../../app.json";
import {
  DEFAULT_APP_IDENTITY as SCRIPT_DEFAULT,
  appIdentity as scriptAppIdentity,
} from "../../scripts/lib/app-identity.mjs";
import { DEFAULT_APP_IDENTITY, appIdentity, currentAppIdentity } from "./app-identity";

// One project in app.json that names the app its own way, whatever the real app.json lists.
vi.mock("../../app.json", async (importOriginal) => {
  const actual = await importOriginal<{ default: { projectOverrides?: object } }>();
  return {
    default: {
      ...actual.default,
      projectOverrides: {
        ...actual.default.projectOverrides,
        "acme-plant": { name: "Plant app", externalId: "plant-app", description: "Plant app" },
      },
    },
  };
});

const PLANT = { name: "Plant app", externalId: "plant-app", description: "Plant app" };

describe("appIdentity", () => {
  it("is Blueprint at the base and for any project without its own name", () => {
    expect(appIdentity(appJson, undefined)).toEqual(DEFAULT_APP_IDENTITY);
    expect(appIdentity(appJson, "some-other-project")).toEqual(DEFAULT_APP_IDENTITY);
    expect(DEFAULT_APP_IDENTITY).toEqual({
      name: "Blueprint",
      externalId: "blueprint",
      description: "Blueprint application",
    });
  });

  it("is the project's own name and id where app.json overrides them", () => {
    expect(appIdentity(appJson, "acme-plant")).toEqual(PLANT);
    expect(currentAppIdentity("acme-plant")).toEqual(PLANT);
    expect(currentAppIdentity("unlisted-project")).toEqual(DEFAULT_APP_IDENTITY);
  });

  it("every override in app.json that names the app resolves to it", () => {
    for (const [project, override] of Object.entries(appJson.projectOverrides ?? {})) {
      const identity = appIdentity(appJson, project);
      for (const key of ["name", "externalId", "description"] as const) {
        const value = (override as Record<string, unknown>)[key];
        if (typeof value === "string") expect(identity[key], project).toBe(value);
      }
    }
  });

  it("an override with only a name keeps the base id and description", () => {
    const json = { ...DEFAULT_APP_IDENTITY, projectOverrides: { p: { name: "Plant view" } } };
    expect(appIdentity(json, "p")).toEqual({ ...DEFAULT_APP_IDENTITY, name: "Plant view" });
  });

  it("falls back to Blueprint for blank values", () => {
    expect(appIdentity({ name: " ", externalId: "" }, undefined)).toEqual(DEFAULT_APP_IDENTITY);
  });

  it("gives the deploy scripts the same answer for every project in app.json", () => {
    expect(SCRIPT_DEFAULT).toEqual(DEFAULT_APP_IDENTITY);
    const projects = [
      undefined,
      "unlisted-project",
      ...appJson.deployments.map((d) => d.project),
      ...Object.keys(appJson.projectOverrides ?? {}),
    ];
    for (const project of projects) {
      expect(scriptAppIdentity(appJson, project)).toEqual(appIdentity(appJson, project));
    }
  });
});
