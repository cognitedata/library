/**
 * REGRESSION: renderWithProviders must supply synchronous app config context.
 *
 * History: Tests failed with "useAppConfig must be used within AppConfigProvider"
 * after components began calling useAppConfig. Wrapper uses AppConfigContext.Provider
 * directly (not async AppConfigProvider) so vi.mock("@/contexts/AppConfigContext") tests
 * remain unaffected.
 *
 * LOCK: defaultTestAppConfigValue + TestAppConfigProvider in renderWithProviders — must not regress.
 */

import { useAppConfig } from "@/contexts/app-config-context";
import {
  defaultTestAppConfigValue,
  renderHookWithProviders,
  renderWithProviders,
} from "@/test-utils/renderWithProviders";
import { screen } from "@testing-library/react";
import { Fragment, createElement } from "react";
import { describe, expect, it } from "vitest";

function ConfigProbe() {
  const { config, isLoading, accessControl } = useAppConfig();
  return createElement(
    Fragment,
    null,
    createElement("span", { "data-testid": "loading" }, String(isLoading)),
    createElement("span", { "data-testid": "asset-space" }, config.Asset?.space ?? ""),
    createElement(
      "span",
      { "data-testid": "superuser-count" },
      String(accessControl.superuserGroupIds.length)
    )
  );
}

describe("renderWithProviders app config (regression)", () => {
  it("renderWithProviders exposes useAppConfig with production-default config", () => {
    renderWithProviders(createElement(ConfigProbe));

    expect(screen.getByTestId("loading")).toHaveTextContent("false");
    expect(screen.getByTestId("asset-space")).toHaveTextContent(
      defaultTestAppConfigValue.config.Asset?.space ?? ""
    );
    expect(screen.getByTestId("superuser-count")).toHaveTextContent("0");
  });

  it("renderHookWithProviders exposes useAppConfig without throwing", () => {
    const { result } = renderHookWithProviders(() => useAppConfig());

    expect(result.current.isLoading).toBe(false);
    expect(result.current.config).toEqual(defaultTestAppConfigValue.config);
    expect(result.current.accessControl).toEqual(defaultTestAppConfigValue.accessControl);
  });
});
