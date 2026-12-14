import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { Tooltip, TooltipScopeClass } from "./legacy-tooltip";
import { markPopupTriggerClosed, markPopupTriggerOpen } from "./open-popup-triggers";

describe("legacy Tooltip", () => {
  const setup = () => {
    render(
      <Tooltip content="Rectangle" position="right">
        <button type="button">go</button>
      </Tooltip>
    );
    return screen.getByRole("button");
  };

  it("nowrap adds the one-line class to the popper", async () => {
    render(
      <Tooltip content="Undo draw rectangle (⌘Z)" position="right" nowrap>
        <button type="button">go</button>
      </Tooltip>
    );
    fireEvent.mouseOver(screen.getByRole("button"));
    const tip = await screen.findByRole("tooltip");
    expect(tip.className).toContain("legacy-tooltip-nowrap");
  });

  it("shows on hover", async () => {
    const button = setup();
    fireEvent.mouseOver(button);
    expect(await screen.findByText("Rectangle")).toBeTruthy();
  });

  it("hides when the button is clicked and stays hidden while the pointer is still on it", async () => {
    const button = setup();
    fireEvent.mouseOver(button);
    await screen.findByText("Rectangle");

    fireEvent.mouseDown(button);
    await waitFor(() => expect(screen.queryByText("Rectangle")).toBeNull());

    // Still hovering, focus stays on the button: no re-open.
    fireEvent.mouseOver(button);
    fireEvent.focus(button);
    await new Promise((r) => setTimeout(r, 400));
    expect(screen.queryByText("Rectangle")).toBeNull();
  });

  it("shows again after the pointer leaves and comes back", async () => {
    const button = setup();
    fireEvent.mouseOver(button);
    await screen.findByText("Rectangle");
    fireEvent.mouseDown(button);
    await waitFor(() => expect(screen.queryByText("Rectangle")).toBeNull());

    fireEvent.mouseOver(document.body);
    fireEvent.mouseOver(button);
    expect(await screen.findByText("Rectangle")).toBeTruthy();
  });

  it("stays hidden while the menu its button opened is open, and shows again after", async () => {
    const button = setup();
    markPopupTriggerOpen(button);
    fireEvent.mouseOver(button);
    await new Promise((r) => setTimeout(r, 50));
    expect(screen.queryByText("Rectangle")).toBeNull();

    markPopupTriggerClosed(button);
    fireEvent.mouseOver(document.body);
    fireEvent.mouseOver(button);
    expect(await screen.findByText("Rectangle")).toBeTruthy();
  });

  it("hides at once when the menu opens while the tooltip shows", async () => {
    const button = setup();
    fireEvent.mouseOver(button);
    await screen.findByText("Rectangle");
    act(() => markPopupTriggerOpen(button));
    await waitFor(() => expect(screen.queryByText("Rectangle")).toBeNull());
    markPopupTriggerClosed(button);
  });

  it("adds the scope class of its provider to the popper", async () => {
    render(
      <TooltipScopeClass.Provider value="some-modal-tooltip">
        <Tooltip content="Help">
          <button type="button">go</button>
        </Tooltip>
      </TooltipScopeClass.Provider>
    );
    fireEvent.mouseOver(screen.getByRole("button"));
    const tip = await screen.findByRole("tooltip");
    expect(tip.className).toContain("some-modal-tooltip");
  });
});
