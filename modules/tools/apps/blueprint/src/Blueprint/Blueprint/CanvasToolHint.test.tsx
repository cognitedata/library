import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { CanvasToolHint } from "./CanvasToolHint";

describe("CanvasToolHint", () => {
  it("explains the path tool", () => {
    render(<CanvasToolHint activeTool="PATH" />);
    expect(screen.getByText(/Double-click or Enter to finish/)).toBeTruthy();
  });

  it("explains the line tool", () => {
    render(<CanvasToolHint activeTool="LINE" />);
    expect(screen.getByText(/Click to place the start, click again to place the end/)).toBeTruthy();
  });

  it("shows nothing for tools that need no explanation", () => {
    const { container } = render(<CanvasToolHint activeTool="RECT" />);
    expect(container.firstChild).toBeNull();
  });
});
