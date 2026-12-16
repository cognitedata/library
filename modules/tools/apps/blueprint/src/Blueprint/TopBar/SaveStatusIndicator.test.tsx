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
  it("shows the last save when there is nothing to save", () => {
    render(<SaveStatusIndicator status={status()} savedText="Saved just now" />);
    expect(screen.getByText("Saved just now")).toBeInTheDocument();
  });

  it("shows Saving… during real write", () => {
    render(
      <SaveStatusIndicator
        status={status({ saving: true, writing: true, reason: "Writing blueprint to CDF" })}
        savedText="Saved 3m ago"
      />
    );
    expect(screen.getByText("Saving…")).toBeInTheDocument();
    expect(screen.queryByText("Saved 3m ago")).toBeNull();
  });

  it("shows the reason with an ellipsis while blocked instead of Saving…", () => {
    render(
      <SaveStatusIndicator
        status={status({ saving: true, writing: false, reason: "Getting pages ready" })}
        savedText="Saved 3m ago"
      />
    );
    expect(screen.getByText("Getting pages ready…")).toBeInTheDocument();
    expect(screen.queryByText("Saving…")).toBeNull();
  });

  it("shows Saving… when saving with no block reason", () => {
    render(
      <SaveStatusIndicator
        status={status({ saving: true, writing: false })}
        savedText="Saved 3m ago"
      />
    );
    expect(screen.getByText("Saving…")).toBeInTheDocument();
  });

  it("renders blocked retry reason with truncation styling", () => {
    const reason = "Failed to save to CDF: rate limit reached (attempt 2), retrying soon";
    const { container } = render(
      <SaveStatusIndicator
        status={status({ saving: true, writing: false, reason })}
        savedText="Saved 3m ago"
      />
    );
    expect(screen.getByText(`${reason}…`)).toBeInTheDocument();
    expect(container.querySelector(".truncate")).toBeInTheDocument();
  });

  it("shows Not saved with a Retry button when saving stopped working", async () => {
    const onRetry = vi.fn();
    render(<SaveStatusIndicator status={status({ failed: true, saving: true, onRetry })} />);
    expect(screen.getByText("Not saved")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalled();
  });

  it("shows Offline instead of a spinner while the browser has no network", () => {
    render(<SaveStatusIndicator status={status({ saving: true, offline: true })} />);
    expect(screen.getByText("Offline, not saved")).toBeInTheDocument();
    expect(screen.queryByText("Saving…")).toBeNull();
  });

  it("lists shapes that were left out of the save", () => {
    render(
      <SaveStatusIndicator
        status={status({
          unsavedShapes: [{ id: "a", type: "RECT", reason: "Shape data couldn't be read" }],
        })}
      />
    );
    expect(screen.getByRole("button", { name: "1 shape not saved" })).toBeInTheDocument();
  });

  it("keeps one fixed-width box in every state, so the top-bar buttons never shift", () => {
    const states: Array<[SaveStatusView, string | undefined]> = [
      [status(), undefined],
      [status(), "Saved just now"],
      [status({ saving: true, writing: true }), undefined],
      [status({ saving: true, reason: "Getting pages ready and a much longer reason" }), undefined],
      [status({ failed: true }), undefined],
      [status({ saving: true, offline: true }), undefined],
      [
        status({ unsavedShapes: [{ id: "s1", type: "RECT", reason: "Rejected" } as never] }),
        undefined,
      ],
    ];
    const { rerender } = render(<SaveStatusIndicator status={states[0][0]} />);
    for (const [view, savedText] of states) {
      rerender(<SaveStatusIndicator status={view} savedText={savedText} />);
      expect(screen.getByTestId("save-status-slot").className).toBe(SAVE_STATUS_SLOT_CLASS);
    }
    expect(SAVE_STATUS_SLOT_CLASS).toMatch(/\bw-44\b/);
    expect(SAVE_STATUS_SLOT_CLASS).toMatch(/\bflex-none\b/);
  });
});
