import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import { ReportsPage, rowMatchesFilters } from "@/pages/ReportsPage";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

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

describe("rowMatchesFilters", () => {
  const base = row();

  it("matches when filters empty", () => {
    expect(rowMatchesFilters(base, "", "", "", "", "")).toBe(true);
  });

  it("filters by name substring case-insensitive via search", () => {
    expect(rowMatchesFilters(base, "alpha", "", "", "", "")).toBe(true);
    expect(rowMatchesFilters(base, "nomatch", "", "", "", "")).toBe(false);
  });

  it("filters by unified search across name, blueprint, and author", () => {
    expect(rowMatchesFilters(base, "bridge", "", "", "", "")).toBe(true);
    expect(rowMatchesFilters(base, "alice@test", "", "", "", "")).toBe(true);
    expect(rowMatchesFilters(base, "report alpha", "", "", "", "")).toBe(true);
  });

  it("filters by author email substring in advanced filters", () => {
    expect(rowMatchesFilters(base, "", "alice", "", "", "")).toBe(true);
    expect(rowMatchesFilters(base, "", "bob", "", "", "")).toBe(false);
  });

  it("filters by blueprint name substring", () => {
    expect(rowMatchesFilters(base, "", "", "bridge", "", "")).toBe(true);
    expect(rowMatchesFilters(base, "", "", "tower", "", "")).toBe(false);
  });

  it("filters by savedAt date range", () => {
    expect(rowMatchesFilters(base, "", "", "", "2025-06-15", "2025-06-15")).toBe(true);
    expect(rowMatchesFilters(base, "", "", "", "2025-06-16", "")).toBe(false);
    expect(rowMatchesFilters(base, "", "", "", "", "2025-06-14")).toBe(false);
  });
});

const { showToast } = vi.hoisted(() => ({ showToast: vi.fn() }));

// Consumed via direct hook import; stubbed to assert toast notifications without full toast UI.
vi.mock("@/components/Toast/ToastProvider", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/components/Toast/ToastProvider")>()),
  useOptionalToast: () => ({ showToast, hideToast: vi.fn() }),
}));

// Consumed via direct hook import; stubbed so test controls report data and mutation state.
vi.mock("@/Blueprint/reports/useSavedReports", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/reports/useSavedReports")>();
  return {
    ...actual,
    useSavedReports: vi.fn(() => ({ data: [], isLoading: false })),
    useDeleteReport: vi.fn(() => ({ mutateAsync: vi.fn(), isPending: false })),
    useDownloadReport: vi.fn(() => ({ mutateAsync: vi.fn(), isPending: false })),
  };
});

import {
  useDeleteReport,
  useDownloadReport,
  useSavedReports,
} from "@/Blueprint/reports/useSavedReports";

describe("Step F — exported function coverage", () => {
  it("covers rowMatchesFilters and ReportsPage exports", () => {
    expect(rowMatchesFilters).toBeDefined();
    expect(ReportsPage).toBeDefined();
  });
});

describe("ReportsPage", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("exports page component", () => {
    expect(ReportsPage).toBeDefined();
  });

  it("renders saved reports title", async () => {
    renderWithProviders(<ReportsPage />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });
    expect(await screen.findByRole("heading", { name: /Reports/i })).toBeInTheDocument();
  });

  it("shows empty filter state when no rows match search", async () => {
    vi.mocked(useSavedReports).mockReturnValue({
      data: [row({ name: "Only report" })],
      isLoading: false,
    } as never);

    const user = userEvent.setup();
    renderWithProviders(<ReportsPage />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });

    await user.type(screen.getByLabelText("Search reports"), "nomatch");
    expect(screen.getByText("No reports match the current filters.")).toBeInTheDocument();
  });

  it("shows loading state while reports are fetching", () => {
    vi.mocked(useSavedReports).mockReturnValue({
      data: undefined,
      isLoading: true,
    } as never);

    renderWithProviders(<ReportsPage />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });
    expect(screen.getByText("Loading reports...")).toBeInTheDocument();
  });

  it("says the list failed to load (e.g. a DMS 400), with Retry, never 'No saved reports yet'", async () => {
    const refetch = vi.fn();
    vi.mocked(useSavedReports).mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      refetch,
    } as never);

    renderWithProviders(<ReportsPage />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });

    expect(screen.getByText("Couldn't load reports")).toBeInTheDocument();
    expect(screen.queryByText("No saved reports yet.")).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(refetch).toHaveBeenCalled();
  });

  it("invokes download mutation from row actions menu", async () => {
    const mutate = vi.fn();
    vi.mocked(useSavedReports).mockReturnValue({
      data: [row({ id: "r99", name: "Download me" })],
      isLoading: false,
    } as never);
    vi.mocked(useDownloadReport).mockReturnValue({
      mutate,
      mutateAsync: vi.fn(),
      isPending: false,
    } as never);

    const user = userEvent.setup();
    renderWithProviders(<ReportsPage />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });

    await user.click(screen.getByRole("button", { name: "Report actions" }));
    await user.click(screen.getByText("Download as PDF"));
    expect(mutate).toHaveBeenCalledWith(
      { reportId: "r99", reportName: "Download me" },
      expect.objectContaining({ onError: expect.any(Function) })
    );

    mutate.mock.calls[0][1].onError(new Error("boom"));
    expect(showToast).toHaveBeenCalledWith({
      title: "Download failed",
      message: "boom",
      variant: "error",
    });
  });

  it("selects two reports and opens compare modal in chronological order", async () => {
    vi.mocked(useSavedReports).mockReturnValue({
      data: [
        row({ id: "r-new", name: "Newer", savedAt: "2025-06-20T12:00:00.000Z" }),
        row({ id: "r-old", name: "Older", savedAt: "2025-06-10T12:00:00.000Z" }),
      ],
      isLoading: false,
    } as never);

    const user = userEvent.setup();
    renderWithProviders(<ReportsPage />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });

    await user.click(screen.getByLabelText("Select Newer"));
    expect(screen.getByText(/pick one more report/i)).toBeInTheDocument();
    await user.click(screen.getByLabelText("Select Older"));
    await user.click(screen.getByRole("button", { name: "Compare (2)" }));
    expect(screen.getByRole("heading", { name: "Compare reports" })).toBeInTheDocument();
  });

  it("opens view modal from row click and clears search", async () => {
    vi.mocked(useSavedReports).mockReturnValue({
      data: [row({ id: "r1", name: "View me" })],
      isLoading: false,
    } as never);

    const user = userEvent.setup();
    renderWithProviders(<ReportsPage />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });

    await user.type(screen.getByLabelText("Search reports"), "view");
    expect(screen.getByLabelText("Clear search")).toBeInTheDocument();
    await user.click(screen.getByLabelText("Clear search"));
    expect(screen.getByLabelText("Search reports")).toHaveValue("");

    await user.click(screen.getByText("View me"));
    expect(screen.getByRole("heading", { name: "View me" })).toBeInTheDocument();
  });

  it("confirms delete from row actions menu", async () => {
    const mutate = vi.fn();
    vi.mocked(useSavedReports).mockReturnValue({
      data: [row({ id: "r-del", name: "Delete me" })],
      isLoading: false,
    } as never);
    vi.mocked(useDeleteReport).mockReturnValue({
      mutate,
      mutateAsync: vi.fn(),
      isPending: false,
    } as never);

    const user = userEvent.setup();
    renderWithProviders(<ReportsPage />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });

    await user.click(screen.getByRole("button", { name: "Report actions" }));
    await user.click(screen.getByText("Delete"));
    expect(screen.getByText("Delete report?")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Delete" }));
    expect(mutate).toHaveBeenCalledWith({ id: "r-del", name: "Delete me" });
  });

  it("shows filtered count footer and clear-all link", async () => {
    vi.mocked(useSavedReports).mockReturnValue({
      data: [row({ id: "r1", name: "Alpha" }), row({ id: "r2", name: "Beta" })],
      isLoading: false,
    } as never);

    const user = userEvent.setup();
    renderWithProviders(<ReportsPage />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });

    await user.type(screen.getByLabelText("Search reports"), "alpha");
    expect(screen.getByText("1 report of 2")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Clear all filters" }));
    expect(screen.getByLabelText("Search reports")).toHaveValue("");
  });
});
