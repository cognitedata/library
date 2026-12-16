import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { Toast } from "./Toast";

describe("Toast", () => {
  it("renders the delete variant as a compact one-row toast with Undo", () => {
    const onClose = vi.fn();
    const onUndo = vi.fn();
    const { container } = render(
      <Toast
        id="t1"
        title="Deleted 2 items"
        variant="delete"
        duration={0}
        action={{ label: "Undo", onClick: onUndo }}
        onClose={onClose}
      />
    );

    expect(screen.getByText("Deleted 2 items")).toBeTruthy();
    // No empty message block is rendered.
    expect(container.querySelectorAll("div").length).toBeLessThanOrEqual(4);

    fireEvent.click(screen.getByRole("button", { name: "Undo" }));
    expect(onUndo).toHaveBeenCalledTimes(1);
    expect(onClose).toHaveBeenCalledWith("t1");
  });

  it("keeps the regular layout when there is a message", () => {
    render(
      <Toast
        id="t2"
        title="Saved"
        message="All changes saved"
        variant="success"
        duration={0}
        onClose={vi.fn()}
      />
    );
    expect(screen.getByText("All changes saved")).toBeTruthy();
  });

  it("with duration 0 has no countdown and never closes on its own", () => {
    vi.useFakeTimers();
    try {
      const onClose = vi.fn();
      render(<Toast id="t3" title="Duplicating…" duration={0} onClose={onClose} />);
      expect(screen.queryByTestId("toast-countdown")).toBeNull();
      vi.advanceTimersByTime(60_000);
      expect(onClose).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it("hides the close button when not dismissible", () => {
    render(<Toast id="t4" title="Deleting…" dismissible={false} onClose={vi.fn()} />);
    expect(screen.queryByRole("button", { name: "Close notification" })).toBeNull();
  });
});
