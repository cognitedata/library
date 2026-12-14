import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { BlueprintLoadingOverlay } from "./BlueprintLoadingOverlay";

describe("BlueprintLoadingOverlay", () => {
  it("shows the reason as the current step and Writing blueprint to CDF as pending while waiting", () => {
    render(
      <BlueprintLoadingOverlay
        variant="saving"
        saveStage="waiting"
        statusText="Getting pages ready"
      />
    );

    expect(screen.getByRole("heading", { name: "Saving blueprint…" })).toBeInTheDocument();
    expect(screen.getByText("Getting pages ready")).toBeInTheDocument();

    const list = screen.getByRole("list", { name: "Saving steps" });
    const items = list.querySelectorAll("li");
    expect(items).toHaveLength(4);

    // Step 1: Connected to CDF (complete)
    expect(items[0]).toHaveTextContent("Connected to CDF");
    expect(items[0]).toHaveAttribute("data-step-status", "complete");

    // Step 2: Waiting reason (current step with spinner)
    expect(items[1]).toHaveTextContent("Getting pages ready");
    expect(items[1]).toHaveAttribute("data-step-status", "current");

    // Step 3: Writing blueprint to CDF (pending)
    expect(items[2]).toHaveTextContent("Writing blueprint to CDF");
    expect(items[2]).toHaveAttribute("data-step-status", "pending");

    // Step 4: Finishing up so you can leave (pending)
    expect(items[3]).toHaveTextContent("Finishing up so you can leave");
    expect(items[3]).toHaveAttribute("data-step-status", "pending");
  });

  it("marks Capturing blueprint & rule changes complete and Writing blueprint to CDF current while writing", () => {
    render(<BlueprintLoadingOverlay variant="saving" saveStage="writing" />);

    const list = screen.getByRole("list", { name: "Saving steps" });
    const items = list.querySelectorAll("li");
    expect(items).toHaveLength(4);

    // Step 1: Connected to CDF (complete)
    expect(items[0]).toHaveTextContent("Connected to CDF");
    expect(items[0]).toHaveAttribute("data-step-status", "complete");

    // Step 2: Capturing blueprint & rule changes (complete)
    expect(items[1]).toHaveTextContent("Capturing blueprint & rule changes");
    expect(items[1]).toHaveAttribute("data-step-status", "complete");

    // Step 3: Writing blueprint to CDF (current with spinner)
    expect(items[2]).toHaveTextContent("Writing blueprint to CDF");
    expect(items[2]).toHaveAttribute("data-step-status", "current");

    // Step 4: Finishing up so you can leave (pending)
    expect(items[3]).toHaveTextContent("Finishing up so you can leave");
    expect(items[3]).toHaveAttribute("data-step-status", "pending");
  });

  it("renders loading steps with appropriate statuses according to loadActiveStepIndex", () => {
    const { rerender } = render(
      <BlueprintLoadingOverlay variant="loading" loadActiveStepIndex={1} />
    );

    let list = screen.getByRole("list", { name: "Loading steps" });
    let items = list.querySelectorAll("li");
    expect(items[0]).toHaveTextContent("Connected to CDF");
    expect(items[0]).toHaveAttribute("data-step-status", "complete");
    expect(items[1]).toHaveTextContent("Loading tags, rules, files & comments");
    expect(items[1]).toHaveAttribute("data-step-status", "current");
    expect(items[2]).toHaveAttribute("data-step-status", "pending");

    rerender(<BlueprintLoadingOverlay variant="loading" loadActiveStepIndex={3} />);
    list = screen.getByRole("list", { name: "Loading steps" });
    items = list.querySelectorAll("li");
    expect(items[1]).toHaveAttribute("data-step-status", "complete");
    expect(items[2]).toHaveAttribute("data-step-status", "complete");
    expect(items[3]).toHaveTextContent("Loading diagrams & annotations");
    expect(items[3]).toHaveAttribute("data-step-status", "current");
    expect(items[4]).toHaveAttribute("data-step-status", "pending");

    rerender(<BlueprintLoadingOverlay variant="loading" loadActiveStepIndex={5} />);
    list = screen.getByRole("list", { name: "Loading steps" });
    items = list.querySelectorAll("li");
    expect(items[4]).toHaveTextContent("Evaluating rules & live sensor data");
    expect(items[4]).toHaveAttribute("data-step-status", "complete");
  });
});
