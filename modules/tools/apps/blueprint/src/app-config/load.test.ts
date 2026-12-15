import { describe, expect, it } from "vitest";
import fixture from "../__mocks__/app-config.fixture.json";
import { AppConfigError } from "./errors";
import { getAppConfig, installAppConfig, loadAppConfig, resetAppConfigForTests } from "./load";

describe("loadAppConfig / installAppConfig / getAppConfig", () => {
  it("throws AppConfigError when getAppConfig is called before installation", () => {
    resetAppConfigForTests();
    expect(() => getAppConfig()).toThrow(AppConfigError);
  });

  it("parses and installs a valid config node", () => {
    const config = loadAppConfig(structuredClone(fixture));
    installAppConfig(config);
    expect(getAppConfig()).toBe(config);
    expect(getAppConfig().agent.externalId).toBe("blueprint-agent");
  });
});
