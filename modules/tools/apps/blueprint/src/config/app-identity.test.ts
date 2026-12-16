import { installTestAppConfig } from "@/__mocks__/app-config";
import { afterEach, describe, expect, it } from "vitest";
import { currentAppIdentity } from "./app-identity";

describe("currentAppIdentity", () => {
  afterEach(() => {
    installTestAppConfig();
  });

  it("reads default identity from the installed config node", () => {
    installTestAppConfig();
    expect(currentAppIdentity()).toEqual({
      name: "Blueprint",
      externalId: "blueprint",
      description: "Blueprint application",
    });
  });

  it("reflects custom identity configured on the config node", () => {
    installTestAppConfig({
      app: { name: "Plant app", externalId: "plant-app", description: "Plant app" },
    });
    expect(currentAppIdentity()).toEqual({
      name: "Plant app",
      externalId: "plant-app",
      description: "Plant app",
    });
  });
});
