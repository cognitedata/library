import type { IBlueprintDMSServiceStatic } from "@/Blueprint/service/IBlueprintDMSService";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { RuleLibraryPage } from "@/pages/RuleLibrary";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

const { ruleLibraryStableConfig, ruleLibraryStableAc } = vi.hoisted(() => ({
  ruleLibraryStableConfig: {
    Asset: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
    "Time Series": { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
    File: { space: "cdf_cdm", externalId: "CogniteFile", version: "v1" },
  },
  ruleLibraryStableAc: { superuserGroupIds: [] as string[], editorGroupIds: [] as string[] },
}));

// Consumed via a direct hook import; stubbed to provide stable view configurations without provider.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({
    config: ruleLibraryStableConfig,
    accessControl: ruleLibraryStableAc,
    application: {},
    isLoading: false,
    canEdit: true,
    setConfig: vi.fn(),
    setAccessControl: vi.fn(),
  }),
}));

// Collaborator parses spreadsheets; stubbed to return mock sheets and rules without xlsx parsing.
vi.mock("@/Blueprint/utils/parseRulesSpreadsheet", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/utils/parseRulesSpreadsheet")>();
  return {
    ...actual,
    listRulesSpreadsheetSheetNames: vi.fn().mockResolvedValue(["Sheet1", "Sheet2"]),
    validateRulesSpreadsheetSheet: vi.fn().mockResolvedValue({ ok: true, warnings: [] }),
    parseRulesSpreadsheet: vi.fn().mockResolvedValue({
      rows: [],
      byCogniteTimeSeriesInstance: new Map(),
      byAsset: new Map(),
      warnings: [],
      schema: "legacy-schema",
    }),
  };
});

// Drawer subcomponent; a lightweight stub exposes update and finish buttons for library tests.
vi.mock("@/Blueprint/RuleGroupDrawer/RuleGroupDrawer", () => ({
  RuleGroupDrawer: ({
    onFinish,
    onUpdate,
    ruleGroup,
  }: {
    onFinish: () => void;
    onUpdate: (group: RuleGroup) => void;
    ruleGroup: RuleGroup;
  }) => (
    <div data-testid="rule-group-editor">
      <span>{ruleGroup.name}</span>
      <button type="button" onClick={() => onUpdate({ ...ruleGroup, name: "Renamed" })}>
        Rename
      </button>
      <button type="button" data-testid="finish-group-editor" onClick={onFinish}>
        Finish editing
      </button>
    </div>
  ),
}));

// Drawer subcomponent; a lightweight stub exposes navigation and bundle creation buttons for tests.
vi.mock("@/Blueprint/RuleGroupDrawer/RuleBundleDrawer", () => ({
  RuleBundleDrawer: ({
    onBack,
    onCreateNewRuleGroupInBundle,
    bundle,
  }: {
    onBack: () => void;
    onCreateNewRuleGroupInBundle: () => void;
    bundle: RuleBundle;
  }) => (
    <div data-testid="bundle-editor">
      <span>{bundle.name}</span>
      <button type="button" onClick={onCreateNewRuleGroupInBundle}>
        New in bundle
      </button>
      <button type="button" onClick={onBack}>
        Back to bundles
      </button>
    </div>
  ),
}));

// Dialog subcomponent; a lightweight stub provides buttons to test sheet selection and confirmation.
vi.mock("@/pages/RuleLibrary/ImportSheetDialog", () => ({
  ImportSheetDialog: ({
    onContinue,
    onCancel,
    onSheetChange,
    selectedSheet,
  }: {
    onContinue: () => void;
    onCancel: () => void;
    onSheetChange: (sheet: string) => void;
    selectedSheet: string;
  }) => (
    <div data-testid="import-sheet-dialog">
      <span>Sheet: {selectedSheet}</span>
      <button type="button" onClick={() => onSheetChange("Sheet2")}>
        Change sheet
      </button>
      <button type="button" onClick={onContinue}>
        Continue import
      </button>
      <button type="button" onClick={onCancel}>
        Cancel import
      </button>
    </div>
  ),
}));

// Modal subcomponent; a lightweight stub provides buttons to trigger import confirmation and cancel.
vi.mock("@/pages/RuleLibrary/ImportConfirmModal", () => ({
  ImportConfirmModal: ({
    onConfirm,
    onCancel,
    loading,
  }: {
    onConfirm: () => void;
    onCancel: () => void;
    loading?: boolean;
  }) => (
    <div data-testid="import-confirm-modal">
      <span>{loading ? "Confirming…" : "Confirm import"}</span>
      <button type="button" onClick={onConfirm}>
        Confirm
      </button>
      <button type="button" onClick={onCancel}>
        Cancel
      </button>
    </div>
  ),
}));

import {
  listRulesSpreadsheetSheetNames,
  validateRulesSpreadsheetSheet,
} from "@/Blueprint/utils/parseRulesSpreadsheet";

function dmsMock(): IBlueprintDMSServiceStatic {
  return {
    saveGlobalRuleGroup: vi.fn().mockResolvedValue(undefined),
    deleteGlobalRuleGroup: vi.fn().mockResolvedValue(undefined),
    saveGlobalRuleBundle: vi.fn().mockResolvedValue(undefined),
    deleteGlobalRuleBundle: vi.fn().mockResolvedValue(undefined),
    fetchGlobalRuleGroupFull: vi.fn().mockResolvedValue(null),
    fetchBundleMemberGroupIds: vi.fn().mockResolvedValue([]),
  } as unknown as IBlueprintDMSServiceStatic;
}

function blueprintMock(): IBlueprintService {
  return {
    listGlobalImportableRuleGroups: vi.fn().mockResolvedValue([
      { id: "g1", name: "Alpha Group" },
      { id: "g2", name: "Beta Group" },
    ]),
    listGlobalImportableRuleBundles: vi.fn().mockResolvedValue([{ id: "b1", name: "Zeta Bundle" }]),
  } as unknown as IBlueprintService;
}

describe("RuleLibraryPage", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("renders the page title", async () => {
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dmsMock(),
    });
    expect(await screen.findByText("Rule Library")).toBeInTheDocument();
  });

  it("shows human-readable rule labels when a group is expanded", async () => {
    const user = userEvent.setup();
    const fullGroup: RuleGroup = {
      id: "g1",
      name: "Alpha Group",
      isGlobal: true,
      rules: [
        {
          id: "r1",
          name: "Has non-closed work order",
          type: "expression",
          expression: "activities_any == true",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "activities",
              extractor: "CURRENT_VALUE",
              relationType: "reverse_direct",
              relationFilterCondition: 'status != "CLOSE" && status != "COMP" && status != "CAN"',
            },
          ],
          output: { fill: "#ef4444" },
        },
      ],
    };
    const dms = dmsMock();
    vi.mocked(dms.fetchGlobalRuleGroupFull).mockResolvedValue(fullGroup);

    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dms,
    });

    await screen.findByText("Alpha Group");
    await user.click(screen.getAllByTitle("Expand conditions")[0]!);
    await waitFor(() => {
      expect(
        screen.getByText(
          'Activities: any where status ≠ "CLOSE" and status ≠ "COMP" and status ≠ "CAN"'
        )
      ).toBeInTheDocument();
    });
    expect(screen.queryByText("activities_any == true")).not.toBeInTheDocument();
  });

  it("filters groups when searching", async () => {
    const user = userEvent.setup();
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dmsMock(),
    });
    await screen.findByText("Rule Library");
    await waitFor(() => {
      expect(screen.getByText("Alpha Group")).toBeInTheDocument();
    });
    const input = screen.getByPlaceholderText("Search rule groups and bundles…");
    await user.type(input, "beta");
    await waitFor(() => {
      expect(screen.queryByText("Alpha Group")).not.toBeInTheDocument();
    });
    expect(screen.getByText("Beta Group")).toBeInTheDocument();
  });

  it("shows loading state while rule library query is pending", () => {
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: {
        listGlobalImportableRuleGroups: vi.fn(() => new Promise(() => {})),
        listGlobalImportableRuleBundles: vi.fn(() => new Promise(() => {})),
      } as unknown as IBlueprintService,
      dmsService: dmsMock(),
    });

    expect(screen.getByText("Loading…")).toBeInTheDocument();
  });

  it("shows error state when rule library query fails", async () => {
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: {
        listGlobalImportableRuleGroups: vi.fn().mockRejectedValue(new Error("CDF down")),
        listGlobalImportableRuleBundles: vi.fn().mockResolvedValue([]),
      } as unknown as IBlueprintService,
      dmsService: dmsMock(),
    });

    expect(await screen.findByText(/Failed to load the rule library/i)).toBeInTheDocument();
  });

  it("shows empty state when no groups or bundles exist", async () => {
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: {
        listGlobalImportableRuleGroups: vi.fn().mockResolvedValue([]),
        listGlobalImportableRuleBundles: vi.fn().mockResolvedValue([]),
      } as unknown as IBlueprintService,
      dmsService: dmsMock(),
    });

    expect(await screen.findByText(/No global rule groups or bundles yet/i)).toBeInTheDocument();
    expect(
      screen.getByText(/Create a rule group or import from a spreadsheet/i)
    ).toBeInTheDocument();
  });

  it("shows loading state while queries are pending", () => {
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: {
        listGlobalImportableRuleGroups: vi.fn(() => new Promise(() => {})),
        listGlobalImportableRuleBundles: vi.fn(() => new Promise(() => {})),
      } as unknown as IBlueprintService,
      dmsService: dmsMock(),
    });

    expect(screen.getByText("Loading…")).toBeInTheDocument();
  });

  it("shows back to Rule Library label when editing a standalone group", async () => {
    const user = userEvent.setup();
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dmsMock(),
    });

    await screen.findByText("Rule Library");
    await user.click(screen.getByRole("button", { name: /New Rule Group/i }));
    expect(screen.getByText("← Back to Rule Library")).toBeInTheDocument();
  });

  it("hides superuser actions for viewers", async () => {
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "viewer@test.com", role: "viewer" },
      blueprintService: blueprintMock(),
      dmsService: dmsMock(),
    });

    await screen.findByText("Rule Library");
    expect(screen.queryByRole("button", { name: /New Rule Group/i })).not.toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: /Import from Spreadsheet/i })
    ).not.toBeInTheDocument();
  });

  it("opens group editor when New Rule Group is clicked", async () => {
    const user = userEvent.setup();
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dmsMock(),
    });

    await screen.findByText("Rule Library");
    await user.click(screen.getByRole("button", { name: /New Rule Group/i }));
    expect(screen.getByTestId("rule-group-editor")).toBeInTheDocument();
    expect(screen.getByText("New Rule Group")).toBeInTheDocument();
  });

  it("returns to list view from group editor", async () => {
    const user = userEvent.setup();
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dmsMock(),
    });

    await screen.findByText("Rule Library");
    await user.click(screen.getByRole("button", { name: /New Rule Group/i }));
    await user.click(screen.getByTestId("finish-group-editor"));
    expect(screen.getByText("Rule Library")).toBeInTheDocument();
    expect(screen.queryByTestId("rule-group-editor")).not.toBeInTheDocument();
  });

  it("opens bundle editor when Edit is clicked on a bundle", async () => {
    const user = userEvent.setup();
    const dms = dmsMock();
    vi.mocked(dms.fetchBundleMemberGroupIds).mockResolvedValue(["g1"]);
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dms,
    });

    await screen.findByText("Zeta Bundle");
    const bundlesSection = screen.getByText("Bundles").closest("section")!;
    await user.click(within(bundlesSection!).getByRole("button", { name: /^Edit$/i }));
    expect(screen.getByTestId("bundle-editor")).toBeInTheDocument();
    expect(screen.getByText("Zeta Bundle")).toBeInTheDocument();
  });

  it("shows back-to-bundle label when editing a group from bundle editor", async () => {
    const user = userEvent.setup();
    const dms = dmsMock();
    vi.mocked(dms.fetchBundleMemberGroupIds).mockResolvedValue(["g1"]);
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dms,
    });

    await screen.findByText("Zeta Bundle");
    const bundlesSection = screen.getByText("Bundles").closest("section")!;
    await user.click(within(bundlesSection!).getByRole("button", { name: /^Edit$/i }));
    await user.click(screen.getByRole("button", { name: /New in bundle/i }));
    expect(screen.getByText("← Back to bundle")).toBeInTheDocument();
  });

  it("shows import warnings and dismisses them", async () => {
    const user = userEvent.setup();
    vi.mocked(listRulesSpreadsheetSheetNames).mockResolvedValueOnce(["Only"]);
    vi.mocked(validateRulesSpreadsheetSheet).mockResolvedValueOnce({
      ok: false,
      warnings: ["Missing rule column"],
    });

    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dmsMock(),
    });

    await screen.findByText("Rule Library");
    const fileInput = document.querySelector('input[type="file"]') as HTMLInputElement;
    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });
    await user.upload(fileInput, file);
    expect(await screen.findByText(/Missing rule column/i)).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: /Dismiss/i }));
    expect(screen.queryByText(/Missing rule column/i)).not.toBeInTheDocument();
  });

  it("opens import sheet dialog for multi-sheet workbooks", async () => {
    const user = userEvent.setup();
    vi.mocked(listRulesSpreadsheetSheetNames).mockResolvedValueOnce(["Alpha", "Beta"]);

    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dmsMock(),
    });

    await screen.findByText("Rule Library");
    const fileInput = document.querySelector('input[type="file"]') as HTMLInputElement;
    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });
    await user.upload(fileInput, file);
    expect(await screen.findByTestId("import-sheet-dialog")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: /Cancel import/i }));
    await waitFor(() => {
      expect(screen.queryByTestId("import-sheet-dialog")).not.toBeInTheDocument();
    });
  });

  it("shows bulk selection toolbar and add-to-bundle selector", async () => {
    const user = userEvent.setup();
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dmsMock(),
    });

    await screen.findByText("Alpha Group");
    await user.click(screen.getByLabelText("Select Alpha Group"));
    expect(screen.getByText("1 selected")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: /Add to Bundle/i }));
    expect(screen.getByRole("combobox")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: /Cancel/i }));
    expect(screen.getByRole("button", { name: /Add to Bundle/i })).toBeInTheDocument();
  });

  it("shows bulk delete confirmation and cancels it", async () => {
    const user = userEvent.setup();
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dmsMock(),
    });

    await screen.findByText("Alpha Group");
    await user.click(screen.getByLabelText("Select Alpha Group"));
    const toolbar = screen.getByText("1 selected").closest("div")!;
    await user.click(within(toolbar).getByRole("button", { name: /^Delete$/i }));
    expect(screen.getByText(/Delete 1 groups\?/i)).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: /^No$/i }));
    expect(screen.queryByText(/Delete 1 groups\?/i)).not.toBeInTheDocument();
  });

  it("clears bulk selection from toolbar", async () => {
    const user = userEvent.setup();
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dmsMock(),
    });

    await screen.findByText("Alpha Group");
    await user.click(screen.getByLabelText("Select Alpha Group"));
    expect(screen.getByText("1 selected")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: /^Clear$/i }));
    expect(screen.queryByText("1 selected")).not.toBeInTheDocument();
  });

  it("opens import confirm modal when spreadsheet import reaches confirm step", async () => {
    const user = userEvent.setup();
    vi.mocked(listRulesSpreadsheetSheetNames).mockResolvedValueOnce(["Only"]);
    vi.mocked(validateRulesSpreadsheetSheet).mockResolvedValueOnce({ ok: true, warnings: [] });

    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dmsMock(),
    });

    await screen.findByText("Rule Library");
    const fileInput = document.querySelector('input[type="file"]') as HTMLInputElement;
    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });
    await user.upload(fileInput, file);
    expect(await screen.findByTestId("import-confirm-modal")).toBeInTheDocument();
  });

  it("changes selected sheet in import sheet dialog", async () => {
    const user = userEvent.setup();
    vi.mocked(listRulesSpreadsheetSheetNames).mockResolvedValueOnce(["Alpha", "Beta"]);

    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dmsMock(),
    });

    await screen.findByText("Rule Library");
    const fileInput = document.querySelector('input[type="file"]') as HTMLInputElement;
    const file = new File(["x"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });
    await user.upload(fileInput, file);
    expect(await screen.findByTestId("import-sheet-dialog")).toBeInTheDocument();
    expect(screen.getByText("Sheet: Alpha")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: /Change sheet/i }));
    expect(screen.getByText("Sheet: Sheet2")).toBeInTheDocument();
  });

  it("selects a bundle from bulk add-to-bundle selector", async () => {
    const user = userEvent.setup();
    const dms = dmsMock();
    vi.mocked(dms.fetchBundleMemberGroupIds).mockResolvedValue([]);
    renderWithProviders(<RuleLibraryPage />, {
      mockClient: createMockCogniteClient(),
      user: { email: "su@test.com", role: "superuser" },
      blueprintService: blueprintMock(),
      dmsService: dms,
    });

    await screen.findByText("Alpha Group");
    await user.click(screen.getByLabelText("Select Alpha Group"));
    await user.click(screen.getByRole("button", { name: /Add to Bundle/i }));
    await user.selectOptions(screen.getByRole("combobox"), "b1");
    await waitFor(() => {
      expect(dms.saveGlobalRuleBundle).toHaveBeenCalled();
    });
  });
});
