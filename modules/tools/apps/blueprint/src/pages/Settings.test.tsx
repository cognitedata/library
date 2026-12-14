import { useSettingsViewModel } from "@/Blueprint/hooks/useSettingsViewModel";
import { APP_SETTINGS_DEFAULTS } from "@/Blueprint/service/app-settings.service";
import { Settings } from "@/pages/Settings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

const mockUseAppConfig = vi.fn();

// Consumed via direct hook import; stubbed to control app settings state without provider setup.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => mockUseAppConfig(),
}));

// Consumed via direct hook import; stubbed to isolate Settings UI from view model logic.
vi.mock("@/Blueprint/hooks/useSettingsViewModel", () => ({
  useSettingsViewModel: vi.fn(),
}));

const mockVm: ReturnType<typeof useSettingsViewModel> = {
  accessControl: { superuserGroupIds: [], editorGroupIds: [] },
  config: APP_SETTINGS_DEFAULTS,
  role: "superuser",
  canAdminister: true,
  groupNameMap: new Map(),
  acDraft: null,
  setAcDraft: vi.fn(),
  acSaving: false,
  acSaveStatus: "idle",
  acEditing: false,
  startAcEdit: vi.fn(),
  cancelAcEdit: vi.fn(),
  handleSaveAccessControl: vi.fn(),
};

describe("Settings", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mockUseAppConfig.mockReturnValue({
      config: APP_SETTINGS_DEFAULTS,
      accessControl: { superuserGroupIds: [], editorGroupIds: [] },
      application: {},
      isLoading: false,
      canEdit: true,
      setConfig: vi.fn(),
      setAccessControl: vi.fn(),
    });
    vi.mocked(useSettingsViewModel).mockReturnValue(mockVm);
  });

  it("shows loading state while app config loads", () => {
    mockUseAppConfig.mockReturnValue({
      config: APP_SETTINGS_DEFAULTS,
      accessControl: { superuserGroupIds: [], editorGroupIds: [] },
      application: {},
      isLoading: true,
      canEdit: true,
      setConfig: vi.fn(),
      setAccessControl: vi.fn(),
    });
    renderWithProviders(<Settings />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "superuser" },
    });
    expect(screen.getByText("Loading settings...")).toBeInTheDocument();
  });

  it("renders application settings heading", async () => {
    renderWithProviders(<Settings />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "superuser" },
    });
    expect(
      await screen.findByRole("heading", { name: /Application Settings/i })
    ).toBeInTheDocument();
  });

  it("renders data model settings and empty group placeholders", () => {
    renderWithProviders(<Settings />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "superuser" },
    });
    expect(screen.getByText("Data Model Settings")).toBeInTheDocument();
    expect(screen.getAllByText("None configured").length).toBeGreaterThanOrEqual(2);
    expect(screen.getByText(APP_SETTINGS_DEFAULTS.Asset!.externalId)).toBeInTheDocument();
  });

  it("shows group names from groupNameMap with tooltip trigger", () => {
    vi.mocked(useSettingsViewModel).mockReturnValue({
      ...mockVm,
      accessControl: { superuserGroupIds: ["42"], editorGroupIds: [] },
      groupNameMap: new Map([["42", "Admin Crew"]]),
    });
    renderWithProviders(<Settings />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "superuser" },
    });
    expect(screen.getByText("Admin Crew")).toBeInTheDocument();
  });

  it("hides edit control when user cannot administer", () => {
    vi.mocked(useSettingsViewModel).mockReturnValue({
      ...mockVm,
      role: "viewer",
      canAdminister: false,
    });
    renderWithProviders(<Settings />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "viewer" },
    });
    expect(screen.queryByRole("button", { name: "Edit" })).not.toBeInTheDocument();
    expect(screen.getByText("Viewer")).toBeInTheDocument();
  });

  it("supports access-control edit, tag input, save error, and saved status", async () => {
    const setAcDraft = vi.fn();
    const handleSaveAccessControl = vi.fn();
    const cancelAcEdit = vi.fn();
    const user = userEvent.setup();

    vi.mocked(useSettingsViewModel).mockReturnValue({
      ...mockVm,
      acEditing: true,
      acDraft: { superuserGroupIds: ["grp-a"], editorGroupIds: [] },
      setAcDraft,
      handleSaveAccessControl,
      cancelAcEdit,
      acSaveStatus: "error",
    });

    const { rerender } = renderWithProviders(<Settings />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "superuser" },
    });

    expect(screen.getByText("Save failed — check console")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Save" }));
    expect(handleSaveAccessControl).toHaveBeenCalled();

    const tagInput = screen.getByPlaceholderText("Add group name and press Enter…");
    await user.type(tagInput, "new-group{enter}");
    expect(setAcDraft).toHaveBeenCalled();

    await user.click(screen.getByRole("button", { name: "Cancel" }));
    expect(cancelAcEdit).toHaveBeenCalled();

    vi.mocked(useSettingsViewModel).mockReturnValue({
      ...mockVm,
      acSaveStatus: "saved",
      acEditing: false,
    });
    rerender(<Settings />);
    expect(screen.getByText("✓ Saved successfully")).toBeInTheDocument();
  });
});
