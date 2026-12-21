import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import {
  SAVE_STATUS_SLOT_CLASS,
  SaveStatusIndicator,
  type SaveStatusView,
} from "./SaveStatusIndicator";

const status = (over: Partial<SaveStatusView> = {}): SaveStatusView => ({
  saving: false,
  failed: false,
  onRetry: vi.fn(),
  unsavedShapes: [],
  onShowShape: vi.fn(),
  onDeleteShape: vi.fn(),
  ...over,
});

describe("SaveStatusIndicator", () => {
  it("renders saved, saving, blocked-reason, offline, and unsaved-shapes states", () => {
    const { rerender } = render(
      <SaveStatusIndicator status={status()} savedText="Saved just now" />
    );
    expect(screen.getByText("Saved just now")).toBeInTheDocument();

    rerender(
      <SaveStatusIndicator
        status={status({ saving: true, writing: true })}
        savedText="Saved 3m ago"
      />
    );
    expect(screen.getByText("Saving…")).toBeInTheDocument();

    rerender(
      <SaveStatusIndicator
        status={status({ saving: true, writing: false, reason: "Getting pages ready" })}
      />
    );
    expect(screen.getByText("Getting pages ready…")).toBeInTheDocument();

    rerender(<SaveStatusIndicator status={status({ saving: true, offline: true })} />);
    expect(screen.getByText("Offline, not saved")).toBeInTheDocument();

    rerender(
      <SaveStatusIndicator
        status={status({ unsavedShapes: [{ id: "a", type: "RECT", reason: "Bad" }] })}
      />
    );
    expect(screen.getByRole("button", { name: "1 shape not saved" })).toBeInTheDocument();
    expect(screen.getByTestId("save-status-slot").className).toBe(SAVE_STATUS_SLOT_CLASS);
  });

  it("shows Not saved with Retry button when failed", async () => {
    const onRetry = vi.fn();
    render(<SaveStatusIndicator status={status({ failed: true, saving: true, onRetry })} />);
    expect(screen.getByText("Not saved")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalled();
  });
});
