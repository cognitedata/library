import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import { useReportMarkdown } from "@/Blueprint/reports/useSavedReports";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ReportComparisonPanel, ReportMarkdownColumn } from "./ReportComparisonPanel";

// Consumed via direct hook import; stubbed to control report markdown query loading and content.
vi.mock("@/Blueprint/reports/useSavedReports", () => ({
  useReportMarkdown: vi.fn(),
}));

function report(name: string, overrides: Partial<SavedBlueprintReport> = {}): SavedBlueprintReport {
  return {
    id: `id-${name}`,
    name,
    markdown: "",
    blueprintExternalId: "bp-1",
    blueprintName: "Unit A",
    savedAt: "2025-06-15T12:00:00.000Z",
    savedByEmail: "alice@test.com",
    ...overrides,
  };
}

const baseMetrics = {
  evaluationWindowHours: 24,
  timeSeriesRulesEvaluated: 10,
  criticalRuleExceedanceMinutes: 60,
  percentTimeOutsideCritical: 5,
  uniqueAssetCount: 3,
  uniqueTimeSeriesCount: 8,
  actionItemCount: 2,
  primaryThemes: [
    {
      theme: "Overpressure",
      condition: "P > 100",
      reason: "Safety risk",
      operatingEnvelopeGuidance: "Keep below 100",
      componentOrEquipmentDescription: "Compressor",
      engineeringBasis: "Design limit",
      reference: "Manual 1",
      recommendation: "Reduce load",
    },
  ],
};

describe("ReportMarkdownColumn", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("shows loading state", () => {
    vi.mocked(useReportMarkdown).mockReturnValue({
      data: undefined,
      isLoading: true,
      isError: false,
      error: null,
    } as never);
    renderWithProviders(<ReportMarkdownColumn report={report("Loading report")} />);
    expect(screen.getByText("Loading report…")).toBeInTheDocument();
  });

  it("shows error message from Error instance", () => {
    vi.mocked(useReportMarkdown).mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      error: new Error("Network failed"),
    } as never);
    renderWithProviders(<ReportMarkdownColumn report={report("Failed report")} />);
    expect(screen.getByText("Network failed")).toBeInTheDocument();
  });

  it("shows fallback error when error is not an Error instance", () => {
    vi.mocked(useReportMarkdown).mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      error: "oops",
    } as never);
    renderWithProviders(<ReportMarkdownColumn report={report("Failed report")} />);
    expect(screen.getByText("Could not load report content.")).toBeInTheDocument();
  });

  it("renders markdown content when loaded", () => {
    vi.mocked(useReportMarkdown).mockReturnValue({
      data: "## Summary\n\nAll clear.",
      isLoading: false,
      isError: false,
      error: null,
    } as never);
    renderWithProviders(<ReportMarkdownColumn report={report("Loaded report")} />);
    expect(screen.getByText("Summary")).toBeInTheDocument();
  });
});

describe("ReportComparisonPanel", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(useReportMarkdown).mockReturnValue({
      data: "Report body",
      isLoading: false,
      isError: false,
      error: null,
    } as never);
  });

  it("renders structural overview when metrics are missing", () => {
    renderWithProviders(
      <ReportComparisonPanel earlier={report("Earlier")} later={report("Later")} />
    );
    expect(screen.getByRole("region", { name: "Comparison overview" })).toBeInTheDocument();
    expect(
      screen.getByText(/Structured comparison metrics are shown when both reports/)
    ).toBeInTheDocument();
    expect(screen.queryByRole("table")).not.toBeInTheDocument();
  });

  it("renders metrics table with worse and better delta shading", () => {
    const earlier = report("Earlier", { comparisonMetrics: baseMetrics });
    const later = report("Later", {
      comparisonMetrics: {
        ...baseMetrics,
        criticalRuleExceedanceMinutes: 120,
        percentTimeOutsideCritical: 2,
        primaryThemes: [
          {
            ...baseMetrics.primaryThemes[0],
            theme: "Improved pressure",
          },
        ],
      },
    });
    const { container } = renderWithProviders(
      <ReportComparisonPanel earlier={earlier} later={later} />
    );
    expect(screen.getByRole("table")).toBeInTheDocument();
    expect(container.querySelector(".text-amber-950, .dark\\:text-amber-100")).toBeTruthy();
    expect(container.querySelector(".text-emerald-950, .dark\\:text-emerald-100")).toBeTruthy();
  });

  it("renders equipment insights for earlier and later reports", () => {
    const earlier = report("Earlier", { comparisonMetrics: baseMetrics });
    const later = report("Later", {
      comparisonMetrics: {
        ...baseMetrics,
        primaryThemes: [
          {
            ...baseMetrics.primaryThemes[0],
            theme: "Later risk",
          },
        ],
      },
    });
    renderWithProviders(<ReportComparisonPanel earlier={earlier} later={later} />);
    expect(screen.getByText("Overpressure")).toBeInTheDocument();
    expect(screen.getByText("Later risk")).toBeInTheDocument();
    expect(screen.getByText("Earlier report")).toBeInTheDocument();
    expect(screen.getByText("Later report")).toBeInTheDocument();
  });

  it("renders neutral delta styling when metrics are equal", () => {
    const metrics = { ...baseMetrics, primaryThemes: [] };
    const earlier = report("Earlier", { comparisonMetrics: metrics });
    const later = report("Later", { comparisonMetrics: { ...metrics } });
    const { container } = renderWithProviders(
      <ReportComparisonPanel earlier={earlier} later={later} />
    );
    const neutralCell = container.querySelector(".text-muted-foreground.tabular-nums");
    expect(neutralCell).toBeTruthy();
  });
});
