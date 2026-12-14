import { CanvasErrorFallback, ErrorBoundary } from "@/components/ErrorBoundary";
import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

function ThrowingChild(): null {
  throw new Error("canvas render failed");
}

describe("ErrorBoundary (canvas)", () => {
  it("renders default fallback when no fallback prop is provided and a child throws", () => {
    const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});

    render(
      <ErrorBoundary>
        <ThrowingChild />
      </ErrorBoundary>
    );

    expect(screen.getByText(/something went wrong/i)).toBeInTheDocument();

    consoleError.mockRestore();
  });

  it("renders canvas fallback when a child throws and keeps the app shell outside the boundary", () => {
    const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});

    render(
      <div data-testid="app-shell">
        <nav data-testid="app-nav">Navigation</nav>
        <ErrorBoundary fallback={<CanvasErrorFallback />}>
          <ThrowingChild />
        </ErrorBoundary>
      </div>
    );

    expect(screen.getByTestId("app-shell")).toBeInTheDocument();
    expect(screen.getByTestId("app-nav")).toBeInTheDocument();
    expect(screen.getByText("The blueprint failed to load.")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Reload page" })).toBeInTheDocument();

    consoleError.mockRestore();
  });
});
