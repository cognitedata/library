import { useSettingsViewModel } from "@/Blueprint/hooks/useSettingsViewModel";
import type { IBlueprintDMSServiceStatic } from "@/Blueprint/service/IBlueprintDMSService";
import { APP_SETTINGS_DEFAULTS } from "@/Blueprint/service/app-settings.service";
import type { User } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import type { CogniteClient } from "@cognite/sdk";
import { act, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const stableSettingsConfig = { ...APP_SETTINGS_DEFAULTS };

const { stableSettingsAc, mockSetConfig, mockSetAccessControl } = vi.hoisted(() => ({
  stableSettingsAc: { superuserGroupIds: ["42"], editorGroupIds: ["99"] },
  mockSetConfig: vi.fn(),
  mockSetAccessControl: vi.fn(),
}));

// Consumed via direct hook import; stubbed to control app configuration and spy on setters.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({
    config: stableSettingsConfig,
    accessControl: stableSettingsAc,
    application: {},
    isLoading: false,
    canEdit: true,
    setConfig: mockSetConfig,
    setAccessControl: mockSetAccessControl,
  }),
}));

function clientWithGroups(): CogniteClient {
  return createMockCogniteClient({
    groups: {
      list: vi.fn().mockResolvedValue([
        { id: 42, name: "Admin Crew" },
        { id: 99, name: "Editors" },
      ]),
    } as unknown as CogniteClient["groups"],
  });
}

function createDmsMock() {
  return {
    saveAppConfig: vi.fn().mockResolvedValue(undefined),
    loadAppConfig: vi.fn().mockResolvedValue(null),
  };
}

const superuser: User = { email: "su@test.com", role: "superuser" };

describe("useSettingsViewModel", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("resolves groupNameMap from client.groups.list", async () => {
    const client = clientWithGroups();
    const mockDms = createDmsMock();

    const { result } = renderHookWithProviders(() => useSettingsViewModel(), {
      mockClient: client,
      user: superuser,
      dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
    });

    await waitFor(() => {
      expect(result.current.groupNameMap.get("42")).toBe("Admin Crew");
      expect(result.current.groupNameMap.get("99")).toBe("Editors");
    });
  });

  it("handleSaveAccessControl is a no-op when acDraft is null", async () => {
    const client = clientWithGroups();
    const mockDms = createDmsMock();

    const { result } = renderHookWithProviders(() => useSettingsViewModel(), {
      mockClient: client,
      user: superuser,
      dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
    });

    await act(async () => {
      await result.current.handleSaveAccessControl();
    });

    expect(mockDms.saveAppConfig).not.toHaveBeenCalled();
    expect(client.instances.upsert).not.toHaveBeenCalled();
  });

  it("handleSaveAccessControl writes only the group lists, then shows them; acSaveStatus goes saved", async () => {
    const client = clientWithGroups();
    const mockDms = createDmsMock();

    const { result } = renderHookWithProviders(() => useSettingsViewModel(), {
      mockClient: client,
      user: superuser,
      dmsService: mockDms as unknown as IBlueprintDMSServiceStatic,
    });

    act(() => {
      result.current.startAcEdit();
    });
    act(() => {
      result.current.setAcDraft({ superuserGroupIds: ["42", "7"], editorGroupIds: ["99"] });
    });

    await act(async () => {
      await result.current.handleSaveAccessControl();
    });

    // View triplets are not edited in Settings, so they are not written (they would copy the
    // app's resolved app.json values into DMS).
    expect(mockDms.saveAppConfig).not.toHaveBeenCalled();
    const upsert = vi.mocked(client.instances.upsert).mock.calls[0]?.[0] as {
      items: Array<{ sources: Array<{ properties: Record<string, unknown> }> }>;
    };
    expect(upsert.items[0]?.sources[0]?.properties).toEqual({
      superuserGroupIds: ["42", "7"],
      editorGroupIds: ["99"],
    });
    expect(mockSetAccessControl).toHaveBeenCalledWith({
      superuserGroupIds: ["42", "7"],
      editorGroupIds: ["99"],
    });
    expect(result.current.acSaveStatus).toBe("saved");
  });
});
