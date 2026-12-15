import { render, screen, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { createTestAppConfig } from "../__mocks__/app-config";
import { AppConfigGate } from "./AppConfigGate";
import { AppConfigLoadError, type AppConfigService } from "./AppConfigService";
import { getAppConfig, resetAppConfigForTests } from "./load";

describe("AppConfigGate", () => {
  it("renders SetupScreen with the problem list and no children when loading fails", async () => {
    resetAppConfigForTests();
    const service: AppConfigService = {
      load: vi.fn(async () => {
        throw new AppConfigLoadError("invalid", "Invalid Blueprint config", [
          "app.name: must be a non-empty string",
          "limits.upsertBatchSize: must be an integer between 1 and 1000",
        ]);
      }),
    };

    render(
      <AppConfigGate service={service}>
        <div data-testid="app-children">App Content</div>
      </AppConfigGate>
    );

    await waitFor(() => {
      expect(screen.getByText(/Blueprint configuration/i)).toBeInTheDocument();
    });
    expect(screen.getByText(/app\.name: must be a non-empty string/i)).toBeInTheDocument();
    expect(screen.getByText(/limits\.upsertBatchSize/i)).toBeInTheDocument();
    expect(screen.getByText(/Deployment/i)).toBeInTheDocument();
    expect(screen.queryByTestId("app-children")).not.toBeInTheDocument();
  });

  it("installs the config and renders children when loading succeeds", async () => {
    resetAppConfigForTests();
    const expected = createTestAppConfig();
    const service: AppConfigService = {
      load: vi.fn(async () => expected),
    };

    render(
      <AppConfigGate service={service}>
        <div data-testid="app-children">App Content</div>
      </AppConfigGate>
    );

    await waitFor(() => {
      expect(screen.getByTestId("app-children")).toBeInTheDocument();
    });
    expect(getAppConfig()).toBe(expected);
  });
});
