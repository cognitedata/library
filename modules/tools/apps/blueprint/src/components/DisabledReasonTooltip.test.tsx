import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { DisabledReasonTooltip } from "./DisabledReasonTooltip";

describe("DisabledReasonTooltip", () => {
  it("renders the child untouched when there is no reason", () => {
    const { container } = render(
      <DisabledReasonTooltip reason={undefined}>
        <button type="button">Apply</button>
      </DisabledReasonTooltip>
    );
    expect(container.firstElementChild?.tagName).toBe("BUTTON");
    expect(container.querySelector("[data-disabled-reason]")).toBeNull();
  });

  it.each([false, null, ""] as const)("treats %p as no reason", (reason) => {
    const { container } = render(
      <DisabledReasonTooltip reason={reason}>
        <button type="button">Apply</button>
      </DisabledReasonTooltip>
    );
    expect(container.querySelector("[data-disabled-reason]")).toBeNull();
  });

  it("wraps a disabled child in an anchor that carries the reason", () => {
    render(
      <DisabledReasonTooltip reason="Saving…">
        <button type="button" disabled>
          Apply
        </button>
      </DisabledReasonTooltip>
    );
    const button = screen.getByRole("button", { name: "Apply" });
    expect(button.parentElement?.getAttribute("data-disabled-reason")).toBe("Saving…");
  });
});
