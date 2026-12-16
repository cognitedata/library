import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

// The shim against the real Cogs button, not the test stub: the busy rules depend on what Cogs
// renders (its classes, its own disabled handling).
vi.mock("@cognite/cogs-real", async () => ({
  Button: (await import("@cognite/cogs-core/button")).Button,
}));

const { Button, BUTTON_SPINNER_CLASS } = await import("./legacy-button");

describe("legacy Button while busy", () => {
  it("keeps its label in place, adds a spinner over it and never the Cogs loading row", () => {
    const { rerender } = render(<Button type="primary">Import</Button>);
    const button = screen.getByRole("button");
    const idleClasses = button.className;

    rerender(
      <Button type="primary" loading busyLabel="Importing…">
        Import
      </Button>
    );
    expect(button).toHaveAttribute("data-busy");
    expect(button).toHaveAttribute("aria-busy", "true");
    expect(button).toHaveAttribute("aria-disabled", "true");
    // Same classes as idle: no `--loading` (extra padding, spinner beside the text), no grey
    // `--disabled` look.
    expect(button.className).toBe(idleClasses);
    expect(button).not.toBeDisabled();
    expect(button.textContent).toContain("Import");
    expect(button.querySelector(`.${BUTTON_SPINNER_CLASS}`)).not.toBeNull();
    expect(screen.getByText("Importing…")).toHaveClass("sr-only");
  });

  it("ignores clicks and the form submit a click would start", () => {
    const onClick = vi.fn();
    const onSubmit = vi.fn((e: { preventDefault: () => void }) => e.preventDefault());
    render(
      <form onSubmit={onSubmit}>
        <Button htmlType="submit" loading onClick={onClick}>
          Save
        </Button>
      </form>
    );
    fireEvent.click(screen.getByRole("button"));
    expect(onClick).not.toHaveBeenCalled();
    expect(onSubmit).not.toHaveBeenCalled();
  });

  it("works again once it is idle", () => {
    const onClick = vi.fn();
    const { rerender } = render(
      <Button loading onClick={onClick}>
        Save
      </Button>
    );
    rerender(<Button onClick={onClick}>Save</Button>);
    const button = screen.getByRole("button");
    fireEvent.click(button);
    expect(onClick).toHaveBeenCalledTimes(1);
    expect(button).not.toHaveAttribute("data-busy");
    expect(button.querySelector(`.${BUTTON_SPINNER_CLASS}`)).toBeNull();
  });

  it("swaps the icon of an icon-only button for the spinner, keeping it icon-only", () => {
    const { rerender } = render(<Button icon="Edit" aria-label="Edit" />);
    const button = screen.getByRole("button", { name: "Edit" });
    expect(button.className).toContain("cogs-button--icon-only");
    rerender(<Button icon="Edit" aria-label="Edit" loading />);
    expect(button.className).toContain("cogs-button--icon-only");
    expect(button).toHaveAttribute("aria-busy", "true");
  });

  it("a caller's disabled still disables an idle button", () => {
    render(<Button disabled>Save</Button>);
    expect(screen.getByRole("button")).toBeDisabled();
  });
});
