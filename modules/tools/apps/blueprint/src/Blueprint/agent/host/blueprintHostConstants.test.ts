import { installTestAppConfig } from "@/__mocks__/app-config";
import { beforeEach, describe, expect, it } from "vitest";
import { blueprintAgentResourceUri, blueprintAgentServerUri } from "./blueprintHostConstants";

describe("blueprintHostConstants", () => {
  beforeEach(() => {
    installTestAppConfig();
  });

  it("names the Atlas server and summary resource after the config node app.externalId", () => {
    expect(blueprintAgentServerUri()).toBe("blueprint://blueprint");
    expect(blueprintAgentResourceUri()).toBe("blueprint://blueprint/summary");

    installTestAppConfig({
      app: { name: "Plant app", externalId: "plant-app", description: "Plant app" },
    });
    expect(blueprintAgentServerUri()).toBe("plant-app://blueprint");
    expect(blueprintAgentResourceUri()).toBe("plant-app://blueprint/summary");
  });
});
