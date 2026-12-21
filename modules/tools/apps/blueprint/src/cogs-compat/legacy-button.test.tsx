import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

vi.mock("@cognite/cogs-real", async () => ({
  Button: (await import("@cognite/cogs-core/button")).Button,
}));

const { Button, BUTTON_SPINNER_CLASS } = await import("./legacy-button");

describe("legacy Button while busy", () => {
  it("keeps its label and size classes in place, adds a spinner over it, and ignores clicks", () => {
    const onClick = vi.fn();
    const { rerender } = render(
      <Button type="primary" onClick={onClick}>
        Import
      </Button>
    );
    const button = screen.getByRole("button");
    const idleClasses = button.className;

    rerender(
      <Button type="primary" loading busyLabel="Importing…" onClick={onClick}>
        Import
      </Button>
    );
    expect(button).toHaveAttribute("data-busy");
    expect(button).toHaveAttribute("aria-busy", "true");
    expect(button).toHaveAttribute("aria-disabled", "true");
    expect(button.className).toBe(idleClasses);
    expect(button).not.toBeDisabled();
    expect(button.querySelector(`.${BUTTON_SPINNER_CLASS}`)).not.toBeNull();
    expect(screen.getByText("Importing…")).toHaveClass("sr-only");

    fireEvent.click(button);
    expect(onClick).not.toHaveBeenCalled();

    rerender(
      <Button type="primary" onClick={onClick}>
        Import
      </Button>
    );
    fireEvent.click(button);
    expect(onClick).toHaveBeenCalledTimes(1);
  });

  it("keeps icon-only button class while busy and respects disabled when idle", () => {
    const { rerender } = render(<Button icon="Edit" aria-label="Edit" loading />);
    expect(screen.getByRole("button", { name: "Edit" }).className).toContain(
      "cogs-button--icon-only"
    );
    rerender(<Button disabled>Save</Button>);
    expect(screen.getByRole("button")).toBeDisabled();
  });
});
