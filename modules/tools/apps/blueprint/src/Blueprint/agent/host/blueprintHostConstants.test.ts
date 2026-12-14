import { afterEach, describe, expect, it, vi } from "vitest";

import { setRuntimeProject } from "@/config/deployment";

import { blueprintAgentResourceUri, blueprintAgentServerUri } from "./blueprintHostConstants";

// One project in app.json that names the app its own way, whatever the real app.json lists.
vi.mock("../../../../app.json", async (importOriginal) => {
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

describe("blueprintHostConstants", () => {
  afterEach(() => setRuntimeProject(undefined));

  it("names the Atlas server and summary resource after the app's id in each project", () => {
    expect(blueprintAgentServerUri("acme-plant")).toBe("plant-app://blueprint");
    expect(blueprintAgentResourceUri("acme-plant")).toBe("plant-app://blueprint/summary");
    expect(blueprintAgentServerUri("another-project")).toBe("blueprint://blueprint");
    expect(blueprintAgentResourceUri("another-project")).toBe("blueprint://blueprint/summary");
  });

  it("follows the project the app runs in by default", () => {
    setRuntimeProject("acme-plant");
    expect(blueprintAgentServerUri()).toBe("plant-app://blueprint");
    setRuntimeProject("another-project");
    expect(blueprintAgentServerUri()).toBe("blueprint://blueprint");
  });
});
