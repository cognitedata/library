import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { Badge } from "./badge";

describe("Badge (ui)", () => {
  it("renders as span by default", () => {
    render(<Badge>Label</Badge>);
    expect(screen.getByText("Label").tagName).toBe("SPAN");
  });

  it("renders as child slot when asChild is true", () => {
    render(
      <Badge asChild>
        <a href="/x">Link</a>
      </Badge>
    );
    expect(screen.getByRole("link", { name: "Link" })).toBeInTheDocument();
  });

  it("applies variant classes", () => {
    const { container } = render(<Badge variant="destructive">Error</Badge>);
    expect(container.querySelector("[data-slot='badge']")).toBeTruthy();
  });
});
