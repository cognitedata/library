import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { describe, expect, it, vi } from "vitest";

import { Task } from "./list-tool-task";

describe("Task", () => {
  it("applies status stroke color when list item has a matching status", () => {
    renderWithProviders(
      <Task
        listItem={{ order: 1, text: "Inspect valve", status: "done" } as never}
        listStatuses={[{ status: "done", styleOverrides: { stroke: "rgb(0, 128, 0)" } }]}
        onChange={vi.fn()}
      />
    );

    const button = screen.getByRole("button", { name: "done" });
    expect(button).toHaveStyle({ color: "rgb(0, 128, 0)" });
  });
});
