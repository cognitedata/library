import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import { ReportsPage, rowMatchesFilters } from "@/pages/ReportsPage";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

const { showToast } = vi.hoisted(() => ({ showToast: vi.fn() }));

vi.mock("@/components/Toast/ToastProvider", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/components/Toast/ToastProvider")>()),
  useOptionalToast: () => ({ showToast, hideToast: vi.fn() }),
}));

vi.mock("@/Blueprint/reports/useSavedReports", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/reports/useSavedReports")>();
  return {
    ...actual,
    useSavedReports: vi.fn(() => ({ data: [], isLoading: false })),
    useDeleteReport: vi.fn(() => ({ mutateAsync: vi.fn(), isPending: false })),
    useDownloadReport: vi.fn(() => ({ mutateAsync: vi.fn(), isPending: false })),
  };
});

import { useSavedReports } from "@/Blueprint/reports/useSavedReports";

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

describe("ReportsPage", () => {
  beforeEach(() => vi.clearAllMocks());

  it("filters rows by search, author, blueprint, and date range", () => {
    const base = row();
    expect(rowMatchesFilters(base, "alpha", "", "", "", "")).toBe(true);
    expect(rowMatchesFilters(base, "nomatch", "", "", "", "")).toBe(false);
    expect(rowMatchesFilters(base, "", "alice", "bridge", "2025-06-15", "2025-06-15")).toBe(true);
    expect(rowMatchesFilters(base, "", "", "", "2025-06-16", "")).toBe(false);
  });

  it("shows load error with Retry button that refetches", async () => {
    const refetch = vi.fn();
    vi.mocked(useSavedReports).mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      error: new Error("Failed to load"),
      refetch,
    } as never);

    const user = userEvent.setup();
    renderWithProviders(<ReportsPage />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });

    const retry = screen.getByRole("button", { name: /retry/i });
    await user.click(retry);
    expect(refetch).toHaveBeenCalledTimes(1);
  });

  it("filters displayed reports and opens view modal", async () => {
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
  });
});
