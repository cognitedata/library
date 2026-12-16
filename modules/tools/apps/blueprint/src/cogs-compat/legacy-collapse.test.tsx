import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

// Collaborator imports SVG icons; a lightweight stub isolates collapse component testing.
vi.mock("./icon-map", () => ({
  resolveIconElement: () => <span data-testid="legacy-icon" />,
}));

import { Collapse, Graphic } from "./legacy-collapse";

describe("legacy-collapse", () => {
  it("renders collapse panels and shows content for the active key", () => {
    const onChange = vi.fn();
    render(
      <Collapse activeKey=".$panel-1" onChange={onChange}>
        <Collapse.Panel key="panel-1" header="Panel 1">
          Content 1
        </Collapse.Panel>
        <Collapse.Panel key="panel-2" header="Panel 2">
          Content 2
        </Collapse.Panel>
      </Collapse>
    );

    expect(screen.getByText("Panel 1")).toBeInTheDocument();
    expect(screen.getByText("Content 1")).toBeInTheDocument();
    expect(screen.queryByText("Content 2")).not.toBeInTheDocument();
  });

  it("calls onChange when a panel header is clicked", () => {
    const onChange = vi.fn();
    render(
      <Collapse activeKey=".$panel-1" onChange={onChange}>
        <Collapse.Panel key="panel-1" header="Panel 1">
          Content 1
        </Collapse.Panel>
        <Collapse.Panel key="panel-2" header="Panel 2">
          Content 2
        </Collapse.Panel>
      </Collapse>
    );

    fireEvent.click(screen.getByText("Panel 2"));
    expect(onChange).toHaveBeenCalledWith(".$panel-2");
  });

  it("renders Graphic with a known icon type", () => {
    render(<Graphic type="Document" />);
    expect(screen.getByTestId("legacy-icon")).toBeInTheDocument();
  });
});
