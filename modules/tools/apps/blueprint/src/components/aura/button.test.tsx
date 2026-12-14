import { Button } from "@/components/aura/button";
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

describe("Aura Button", () => {
  it("renders with label", () => {
    render(<Button>Send message</Button>);
    expect(screen.getByRole("button", { name: "Send message" })).toBeInTheDocument();
  });

  it("supports disabled state", () => {
    render(<Button disabled>Disabled</Button>);
    expect(screen.getByRole("button", { name: "Disabled" })).toBeDisabled();
  });

  it("renders child element when asChild is true", () => {
    render(
      <Button asChild>
        <a href="/docs">Docs</a>
      </Button>
    );
    expect(screen.getByRole("link", { name: "Docs" })).toBeInTheDocument();
  });
});
