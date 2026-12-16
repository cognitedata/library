import { ConfirmDeleteDialog } from "@/components/ConfirmDeleteDialog";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

// Third-party UI library; a stub renders plain elements so the test can query them.
vi.mock("@cognite/cogs.js", async () => {
  const actual = await vi.importActual<typeof import("@cognite/cogs.js")>("@cognite/cogs.js");
  return {
    ...actual,
    Modal: ({
      visible,
      title,
      children,
      layer,
      footer,
      onCancel,
    }: {
      visible: boolean;
      title: string;
      children: React.ReactNode;
      layer?: string;
      footer?: React.ReactNode;
      onCancel?: () => void;
    }) =>
      visible ? (
        <div data-testid="modal" data-layer={layer ?? ""}>
          <h2>{title}</h2>
          {children}
          <div>{footer}</div>
          <button type="button" onClick={onCancel}>
            Cancel
          </button>
        </div>
      ) : null,
  };
});

describe("ConfirmDeleteDialog", () => {
  it("opens on the confirm layer so it stacks above the modal that opened it", () => {
    renderWithProviders(
      <ConfirmDeleteDialog
        open
        title="Delete shape?"
        description="Remove it."
        onConfirm={vi.fn()}
        onCancel={vi.fn()}
      />
    );

    expect(screen.getByTestId("modal")).toHaveAttribute("data-layer", "confirm");
  });

  it("calls onConfirm when delete is clicked", async () => {
    const onConfirm = vi.fn();
    renderWithProviders(
      <ConfirmDeleteDialog
        open
        title="Delete shape?"
        description="Remove it."
        onConfirm={onConfirm}
        onCancel={vi.fn()}
      />
    );

    await userEvent.click(screen.getByRole("button", { name: "Delete" }));
    expect(onConfirm).toHaveBeenCalled();
  });
});
