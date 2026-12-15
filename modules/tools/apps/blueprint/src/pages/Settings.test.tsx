import { useSettingsViewModel } from "@/Blueprint/hooks/useSettingsViewModel";
import { createTestAppSettings } from "@/__mocks__/app-config";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { Settings } from "./Settings";

vi.mock("@/Blueprint/hooks/useSettingsViewModel", () => ({
  useSettingsViewModel: vi.fn(),
}));

vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: vi.fn(),
}));

describe("Settings page", () => {
  beforeEach(() => {
    vi.mocked(useAppConfig).mockReturnValue({
      config: createTestAppSettings(),
      application: { agentExternalId: "blueprint-agent" },
      accessControl: {
        superuserGroupIds: ["blueprint-superusers"],
        editorGroupIds: ["blueprint-editors"],
      },
      isLoading: false,
      canEdit: false,
      setConfig: vi.fn(),
      setAccessControl: vi.fn(),
    });

    vi.mocked(useSettingsViewModel).mockReturnValue({
      accessControl: {
        superuserGroupIds: ["blueprint-superusers"],
        editorGroupIds: ["blueprint-editors"],
      },
      config: createTestAppSettings(),
      role: "superuser",
      canAdminister: true,
      groupNameMap: new Map(),
    });
  });

  it("renders access control groups and view triplets read-only with no Edit or Save button", () => {
    render(<Settings />);

    expect(screen.getByText("Application Settings")).toBeInTheDocument();
    expect(screen.getByText("blueprint-superusers")).toBeInTheDocument();
    expect(screen.getByText("blueprint-editors")).toBeInTheDocument();
    expect(screen.getByText("CogniteAsset")).toBeInTheDocument();
    expect(
      screen.getAllByText(/deployed with the Cognite Toolkit module/i).length
    ).toBeGreaterThanOrEqual(1);
    expect(screen.queryByRole("button", { name: /edit/i })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /save/i })).not.toBeInTheDocument();
  });
});
