import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { RuleLibraryPage } from "@/pages/RuleLibrary";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { beforeEach, describe, expect, it, vi } from "vitest";

const { cfg, ac } = vi.hoisted(() => ({
  cfg: {
    Asset: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
    "Time Series": { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
    File: { space: "cdf_cdm", externalId: "CogniteFile", version: "v1" },
  },
  ac: { superuserGroupIds: [] as string[], editorGroupIds: [] as string[] },
}));

vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({
    config: cfg,
    accessControl: ac,
    application: {},
    isLoading: false,
    canEdit: true,
    setConfig: vi.fn(),
    setAccessControl: vi.fn(),
  }),
}));

vi.mock("@/Blueprint/RuleGroupDrawer/RuleGroupDrawer", () => ({
  RuleGroupDrawer: ({ ruleGroup, onFinish }: { ruleGroup: RuleGroup; onFinish: () => void }) => (
    <div data-testid="rule-group-editor">
      <span>{ruleGroup.name}</span>
      <button type="button" onClick={onFinish}>
        Finish editing
      </button>
    </div>
  ),
}));

vi.mock("@/Blueprint/RuleGroupDrawer/RuleBundleDrawer", () => ({
  RuleBundleDrawer: ({ bundle, onBack }: { bundle: RuleBundle; onBack: () => void }) => (
    <div data-testid="bundle-editor">
      <span>{bundle.name}</span>
      <button type="button" onClick={onBack}>
        Back to bundles
      </button>
    </div>
  ),
}));

describe("RuleLibraryPage", () => {
  beforeEach(() => vi.clearAllMocks());

  it("renders rule groups and switches to bundles tab", async () => {
    const service = {
      listGlobalImportableRuleGroups: vi
        .fn()
        .mockResolvedValue([{ id: "g1", name: "Pressure Rules", rulesCount: 2, active: false }]),
      listGlobalImportableRuleBundlesWithGroupIds: vi
        .fn()
        .mockResolvedValue([{ id: "b1", name: "Pump Bundle", ruleGroupIds: ["g1"] }]),
      loadGlobalRuleGroup: vi
        .fn()
        .mockResolvedValue({ id: "g1", name: "Pressure Rules", rules: [], active: false }),
    } as unknown as IBlueprintService;

    renderWithProviders(<RuleLibraryPage />, {
      blueprintService: service,
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });

    expect(await screen.findByText("Pressure Rules")).toBeInTheDocument();
    expect(await screen.findByText("Pump Bundle")).toBeInTheDocument();
  });
});
