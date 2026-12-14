import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import { renderWithProviders, screen } from "@/test-utils";
import { fireEvent, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { SaveBlueprintReportDialog } from "./SaveBlueprintReportDialog";

const { mutateAsync, showToast, onOpenChange, onSaved, isPending } = vi.hoisted(() => ({
  mutateAsync: vi.fn(),
  showToast: vi.fn(),
  onOpenChange: vi.fn(),
  onSaved: vi.fn(),
  isPending: { value: false },
}));

// Consumed via direct hook import; stubbed to spy on report save mutations and loading state.
vi.mock("@/Blueprint/reports/useSavedReports", () => ({
  useSaveReport: () => ({
    mutateAsync,
    isPending: isPending.value,
  }),
}));

// Consumed via direct hook import; stubbed to verify toast calls without mounting a toast container.
vi.mock("@/components/Toast", () => ({
  useToast: () => ({ showToast, hideToast: vi.fn() }),
}));

const savedReport: SavedBlueprintReport = {
  id: "report-1",
  name: "My Report",
  markdown: "# Report",
  blueprintExternalId: "bp-1",
  blueprintName: "Test BP",
  savedByEmail: "user@test.com",
  savedAt: "2026-08-04T00:00:00.000Z",
};

const defaultProps = {
  open: true,
  onOpenChange,
  markdown: "# Report",
  blueprintExternalId: "bp-1",
  blueprintName: "Test BP",
  savedByEmail: "user@test.com",
  defaultName: "My Report",
  onSaved,
};

describe("SaveBlueprintReportDialog", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mutateAsync.mockResolvedValue(savedReport);
  });

  it("does not render when closed", () => {
    renderWithProviders(<SaveBlueprintReportDialog {...defaultProps} open={false} />);
    expect(screen.queryByText("Save blueprint report")).not.toBeInTheDocument();
  });

  it("renders when open and closes via Cancel", () => {
    renderWithProviders(<SaveBlueprintReportDialog {...defaultProps} />);

    expect(screen.getByText("Save blueprint report")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(onOpenChange).toHaveBeenCalledWith(false);
  });

  it("saves successfully and calls onSaved", async () => {
    renderWithProviders(<SaveBlueprintReportDialog {...defaultProps} />);

    fireEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => {
      expect(mutateAsync).toHaveBeenCalledWith({
        report: expect.objectContaining({
          name: "My Report",
          markdown: "# Report",
          blueprintExternalId: "bp-1",
        }),
        userEmail: "user@test.com",
      });
      expect(onOpenChange).toHaveBeenCalledWith(false);
      expect(onSaved).toHaveBeenCalledWith(savedReport);
    });
  });

  it("shows error toast when save fails", async () => {
    mutateAsync.mockRejectedValue(new Error("Save failed"));

    renderWithProviders(<SaveBlueprintReportDialog {...defaultProps} />);
    fireEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => {
      expect(showToast).toHaveBeenCalledWith(
        expect.objectContaining({
          title: "Could not save report",
          message: "Save failed",
          variant: "error",
        })
      );
    });
    expect(onOpenChange).not.toHaveBeenCalled();
    expect(onSaved).not.toHaveBeenCalled();
  });

  it("disables Save when report name is empty", () => {
    renderWithProviders(<SaveBlueprintReportDialog {...defaultProps} defaultName="" />);

    const saveButton = screen.getByRole("button", { name: "Save" });
    expect(saveButton).toBeDisabled();

    fireEvent.change(screen.getByLabelText("Report name"), {
      target: { value: "   " },
    });
    expect(saveButton).toBeDisabled();
  });

  it("shows generic error toast when save rejects with a non-Error value", async () => {
    mutateAsync.mockRejectedValue("network down");

    renderWithProviders(<SaveBlueprintReportDialog {...defaultProps} />);
    fireEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => {
      expect(showToast).toHaveBeenCalledWith(
        expect.objectContaining({
          title: "Could not save report",
          message: "An unexpected error occurred.",
          variant: "error",
        })
      );
    });
  });

  it("shows Save as busy, same label, while the mutation is pending", () => {
    isPending.value = true;
    try {
      renderWithProviders(<SaveBlueprintReportDialog {...defaultProps} />);
      const save = screen.getByRole("button", { name: "Save" });
      expect(save).toHaveAttribute("aria-busy", "true");
      expect(save).toHaveAttribute("data-busy-label", "Saving…");
    } finally {
      isPending.value = false;
    }
  });

  it("does not save when report name is only whitespace", async () => {
    renderWithProviders(<SaveBlueprintReportDialog {...defaultProps} defaultName="   " />);
    const saveButton = screen.getByRole("button", { name: "Save" });
    fireEvent.click(saveButton);
    await waitFor(() => {
      expect(mutateAsync).not.toHaveBeenCalled();
    });
  });

  it("saves successfully without onSaved callback", async () => {
    renderWithProviders(<SaveBlueprintReportDialog {...defaultProps} onSaved={undefined} />);
    fireEvent.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => {
      expect(mutateAsync).toHaveBeenCalled();
      expect(onOpenChange).toHaveBeenCalledWith(false);
    });
  });
});
