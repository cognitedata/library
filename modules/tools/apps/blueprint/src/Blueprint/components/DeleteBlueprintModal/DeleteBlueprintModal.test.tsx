import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { DeleteBlueprintModal } from "./DeleteBlueprintModal";

describe("DeleteBlueprintModal", () => {
  it("keeps the Delete title and button, and says the blueprint can be restored", async () => {
    const onConfirm = vi.fn();
    renderWithProviders(
      <DeleteBlueprintModal
        name="Plant A"
        isDeleting={false}
        onCancel={vi.fn()}
        onConfirm={onConfirm}
      />
    );

    expect(screen.getByText("Delete blueprint")).toBeInTheDocument();
    expect(screen.getByText(/Are you sure you want to delete/)).toHaveTextContent(
      "Are you sure you want to delete Plant A? You can restore it from Recently deleted."
    );
    expect(screen.queryByText(/irreversible/)).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Delete" }));
    expect(onConfirm).toHaveBeenCalledTimes(1);
  });

  it("asks before Delete permanently and keeps saying it is irreversible", async () => {
    const onCancel = vi.fn();
    const onConfirm = vi.fn();
    renderWithProviders(
      <DeleteBlueprintModal
        variant="permanent"
        name="Plant A"
        isDeleting={false}
        onCancel={onCancel}
        onConfirm={onConfirm}
      />
    );

    expect(screen.getByText("Delete blueprint permanently")).toBeInTheDocument();
    expect(screen.getByText(/permanently delete/)).toHaveTextContent(
      "Are you sure you want to permanently delete Plant A? This is irreversible."
    );
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(onCancel).toHaveBeenCalledTimes(1);
    await userEvent.click(screen.getByRole("button", { name: "Delete permanently" }));
    expect(onConfirm).toHaveBeenCalledTimes(1);
  });

  it("is closed without a name", () => {
    renderWithProviders(
      <DeleteBlueprintModal name={null} isDeleting={false} onCancel={vi.fn()} onConfirm={vi.fn()} />
    );
    expect(screen.queryByText("Delete blueprint")).not.toBeInTheDocument();
  });
});
