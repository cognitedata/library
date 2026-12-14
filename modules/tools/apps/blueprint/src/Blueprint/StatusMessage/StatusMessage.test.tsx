import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import StatusMessage from "./StatusMessage";

describe("StatusMessage", () => {
  it("renders loading state", () => {
    render(<StatusMessage type="Loading" message="Loading..." />);
    expect(screen.getByText("Loading...")).toBeInTheDocument();
  });

  it("renders missing blueprints state", () => {
    render(<StatusMessage type="Missing.Blueprints" message="No blueprints" />);
    expect(screen.getByText("No blueprints")).toBeInTheDocument();
  });

  it("renders missing datapoints state", () => {
    render(<StatusMessage type="Missing.Datapoints" message="No datapoints" />);
    expect(screen.getByText("No datapoints")).toBeInTheDocument();
  });

  it("renders error state", () => {
    render(<StatusMessage type="Error" message="An error occurred" />);
    expect(screen.getByText("An error occurred")).toBeInTheDocument();
  });

  it("renders message without graphic for unknown type", () => {
    render(<StatusMessage type={"Unknown" as never} message="Fallback message" />);
    expect(screen.getByText("Fallback message")).toBeInTheDocument();
    expect(screen.queryByRole("img")).not.toBeInTheDocument();
  });
});
