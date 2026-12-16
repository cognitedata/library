import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { Tooltip, TooltipContent, TooltipTrigger } from "./tooltip";

describe("Tooltip", () => {
  it("renders tooltip content with side-specific arrow classes when open", () => {
    render(
      <Tooltip open>
        <TooltipTrigger asChild>
          <button type="button">Hover me</button>
        </TooltipTrigger>
        <TooltipContent side="right">Right tooltip</TooltipContent>
      </Tooltip>
    );

    expect(screen.getByTestId("tooltip-content")).toHaveTextContent("Right tooltip");
    expect(screen.getByTestId("tooltip-content").className).toContain("slide-in-from-left-2");
  });

  it.each(["bottom", "left", "top"] as const)(
    "renders tooltip content for %s placement",
    (side) => {
      render(
        <Tooltip open>
          <TooltipTrigger asChild>
            <button type="button">Trigger</button>
          </TooltipTrigger>
          <TooltipContent side={side}>{side} tooltip</TooltipContent>
        </Tooltip>
      );

      expect(screen.getByTestId("tooltip-content")).toHaveTextContent(`${side} tooltip`);
    }
  );
});
