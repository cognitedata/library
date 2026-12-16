import { ServiceContext, type ServiceContextType } from "@/Blueprint/providers/ServiceProvider";
import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import BlueprintService from "@/Blueprint/service/blueprint.service";
import { createTestAppConfig, installTestAppConfig } from "@/__mocks__/app-config";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { render, screen, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it } from "vitest";
import { AppConfigProvider, useAppConfig } from "./AppConfigContext";

function ConfigInspector() {
  const { config, application, accessControl, isLoading } = useAppConfig();
  return (
    <div>
      <span data-testid="loading">{String(isLoading)}</span>
      <span data-testid="asset-view">{config.Asset?.externalId ?? ""}</span>
      <span data-testid="agent-id">{application.agentExternalId ?? ""}</span>
      <span data-testid="editors">{accessControl.editorGroupIds.join(",")}</span>
    </div>
  );
}

describe("AppConfigContext", () => {
  beforeEach(() => {
    installTestAppConfig();
  });

  it("provides dataModelSettings, application, and accessControl from the installed config node", async () => {
    const custom = createTestAppConfig({
      accessControl: {
        superuserGroupIds: ["custom-superusers"],
        editorGroupIds: ["custom-editors"],
      },
    });
    installTestAppConfig(custom);

    const client = createMockCogniteClient();
    const user = { email: "test@example.com", role: "viewer" as const };
    const serviceValue: ServiceContextType = {
      client,
      blueprintService: new BlueprintService(client, user),
      dmsService: BlueprintDMSService,
      user,
    };

    render(
      <ServiceContext.Provider value={serviceValue}>
        <AppConfigProvider>
          <ConfigInspector />
        </AppConfigProvider>
      </ServiceContext.Provider>
    );

    await waitFor(() => {
      expect(screen.getByTestId("loading").textContent).toBe("false");
    });
    expect(screen.getByTestId("asset-view").textContent).toBe("CogniteAsset");
    expect(screen.getByTestId("agent-id").textContent).toBe("blueprint-agent");
    expect(screen.getByTestId("editors").textContent).toBe("custom-editors");
    expect(client.instances.retrieve).not.toHaveBeenCalled();
  });
});
