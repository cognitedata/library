import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ReportsSidebar } from "./ReportsSidebar";

function row(overrides: Partial<SavedBlueprintReport> = {}): SavedBlueprintReport {
  return {
    id: "r1",
    name: "Report Alpha",
    markdown: "",
    blueprintExternalId: "bp1",
    blueprintName: "Bridge Unit",
    savedAt: "2025-06-15T12:00:00.000Z",
    savedByEmail: "alice@test.com",
    ...overrides,
  };
}

const baseProps = {
  reports: [row()],
  isLoading: false,
  selectedId: null as string | null,
  draftActive: false,
  searchQuery: "",
  onSearchChange: vi.fn(),
  onSelectReport: vi.fn(),
  onCreateNew: vi.fn(),
  createDisabled: false,
};

describe("ReportsSidebar", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("shows loading state", () => {
    renderWithProviders(<ReportsSidebar {...baseProps} isLoading reports={[]} />);
    expect(screen.getByText("Loading reports…")).toBeInTheDocument();
  });

  it("shows empty state when there are no reports", () => {
    renderWithProviders(<ReportsSidebar {...baseProps} reports={[]} />);
    expect(screen.getByText("No saved reports yet for this blueprint.")).toBeInTheDocument();
  });

  it("shows no search matches message", () => {
    renderWithProviders(
      <ReportsSidebar {...baseProps} searchQuery="nomatch" reports={[row({ name: "Other" })]} />
    );
    expect(screen.getByText("No reports match your search.")).toBeInTheDocument();
  });

  it("calls onSearchChange when typing in search", async () => {
    const user = userEvent.setup();
    const onSearchChange = vi.fn();
    renderWithProviders(<ReportsSidebar {...baseProps} onSearchChange={onSearchChange} />);
    await user.type(screen.getByLabelText("Search reports by title or author"), "alpha");
    expect(onSearchChange).toHaveBeenCalled();
  });

  it("selects a report on row click", async () => {
    const user = userEvent.setup();
    const onSelectReport = vi.fn();
    renderWithProviders(
      <ReportsSidebar {...baseProps} onSelectReport={onSelectReport} selectedId="r1" />
    );
    await user.click(screen.getByText("Report Alpha"));
    expect(onSelectReport).toHaveBeenCalledWith("r1");
  });

  it("does not highlight selection when draft is active", () => {
    renderWithProviders(
      <ReportsSidebar {...baseProps} selectedId="r1" draftActive searchQuery="" />
    );
    const button = screen.getByText("Report Alpha").closest("button");
    expect(button?.className).not.toContain("border-l-primary");
  });

  it("disables create button when createDisabled is true", () => {
    renderWithProviders(<ReportsSidebar {...baseProps} createDisabled />);
    expect(screen.getByLabelText("Generate new report")).toBeDisabled();
  });

  it("calls onCreateNew when create button is clicked", async () => {
    const user = userEvent.setup();
    const onCreateNew = vi.fn();
    renderWithProviders(<ReportsSidebar {...baseProps} onCreateNew={onCreateNew} />);
    await user.click(screen.getByLabelText("Generate new report"));
    expect(onCreateNew).toHaveBeenCalled();
  });

  it("downloads report when download action is chosen", async () => {
    const user = userEvent.setup();
    const onDownloadReport = vi.fn();
    renderWithProviders(<ReportsSidebar {...baseProps} onDownloadReport={onDownloadReport} />);
    await user.click(screen.getByLabelText("Report actions"));
    await user.click(screen.getByText("Download as PDF"));
    expect(onDownloadReport).toHaveBeenCalledWith("r1", "Report Alpha");
  });

  it("confirms delete when delete action is chosen", async () => {
    const user = userEvent.setup();
    const onDeleteReport = vi.fn();
    renderWithProviders(<ReportsSidebar {...baseProps} onDeleteReport={onDeleteReport} />);
    await user.click(screen.getByLabelText("Report actions"));
    await user.click(screen.getByText("Delete"));
    expect(screen.getByText("Delete report?")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Delete" }));
    expect(onDeleteReport).toHaveBeenCalledWith("r1");
  });

  it("omits download and delete menu items when handlers are not provided", async () => {
    const user = userEvent.setup();
    renderWithProviders(<ReportsSidebar {...baseProps} />);
    await user.click(screen.getByLabelText("Report actions"));
    expect(screen.queryByText("Download as PDF")).not.toBeInTheDocument();
    expect(screen.queryByText("Delete")).not.toBeInTheDocument();
  });

  describe("list states", () => {
    it("says the list failed to load, with Retry, never 'No saved reports yet'", async () => {
      const onRetry = vi.fn();
      renderWithProviders(
        <ReportsSidebar {...baseProps} reports={[]} loadFailed onRetry={onRetry} />
      );
      expect(screen.getByText("Couldn't load reports")).toBeInTheDocument();
      expect(screen.queryByText(/No saved reports yet/)).not.toBeInTheDocument();
      await userEvent.click(screen.getByRole("button", { name: "Retry" }));
      expect(onRetry).toHaveBeenCalled();
    });

    it("keeps the listed reports when a refresh fails, and offers Retry", () => {
      renderWithProviders(<ReportsSidebar {...baseProps} loadFailed onRetry={vi.fn()} />);
      expect(screen.getByText("Report Alpha")).toBeInTheDocument();
      expect(screen.getByRole("status")).toHaveTextContent("Couldn't refresh");
    });

    it("shows Refreshing… in the same fixed status line", () => {
      const { rerender } = renderWithProviders(<ReportsSidebar {...baseProps} />);
      const status = screen.getByRole("status");
      expect(status).toHaveTextContent("");
      rerender(<ReportsSidebar {...baseProps} isRefreshing />);
      expect(screen.getByRole("status")).toBe(status);
      expect(status).toHaveTextContent("Refreshing…");
    });
  });
});
