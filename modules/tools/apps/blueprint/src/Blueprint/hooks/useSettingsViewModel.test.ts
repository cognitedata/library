import { useSettingsViewModel } from "@/Blueprint/hooks/useSettingsViewModel";
import { ServiceContext, type ServiceContextType } from "@/Blueprint/providers/ServiceProvider";
import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import BlueprintService from "@/Blueprint/service/blueprint.service";
import { createTestAppSettings } from "@/__mocks__/app-config";
import { AppConfigContext } from "@/contexts/app-config-context";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHook, waitFor } from "@testing-library/react";
import { type ReactNode, createElement } from "react";
import { describe, expect, it, vi } from "vitest";

describe("useSettingsViewModel", () => {
  it("exposes read-only accessControl, config, role, and resolved group names", async () => {
    const client = createMockCogniteClient();
    vi.mocked(client.groups.list).mockResolvedValue([
      { id: 101, name: "Blueprint Editors" },
      { id: 202, name: "Blueprint Superusers" },
    ] as never);

    const user = {
      email: "admin@example.com",
      role: "superuser" as const,
    };
    const serviceValue: ServiceContextType = {
      client,
      blueprintService: new BlueprintService(client, user),
      dmsService: BlueprintDMSService,
      user,
    };

    const configValue = {
      config: createTestAppSettings(),
      application: {},
      accessControl: {
        superuserGroupIds: ["202"],
        editorGroupIds: ["101"],
      },
      isLoading: false,
      canEdit: false,
      setConfig: vi.fn(),
      setAccessControl: vi.fn(),
    };

    const wrapper = ({ children }: { children: ReactNode }) =>
      createElement(
        ServiceContext.Provider,
        { value: serviceValue },
        createElement(AppConfigContext.Provider, { value: configValue }, children)
      );

    const { result } = renderHook(() => useSettingsViewModel(), { wrapper });

    expect(result.current.role).toBe("superuser");
    expect(result.current.canAdminister).toBe(true);
    expect(result.current.accessControl.editorGroupIds).toEqual(["101"]);

    await waitFor(() => {
      expect(result.current.groupNameMap.get("101")).toBe("Blueprint Editors");
    });
    expect(result.current.groupNameMap.get("202")).toBe("Blueprint Superusers");
  });
});
