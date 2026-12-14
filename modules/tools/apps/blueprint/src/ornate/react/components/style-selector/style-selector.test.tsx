import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { PRESET_COLORS, getDefaultToolStyles } from "../../../utils/colors";
import { StyleSelector } from "./style-selector";

const RED = PRESET_COLORS[9] as (typeof PRESET_COLORS)[number];
const RED_HEX = RED.hex().toLowerCase();
const style = { fill: "#ff0000", stroke: "#00ff00", strokeWidth: 2 };

describe("StyleSelector", () => {
  it("labels text paint separately and defaults both frame colors to None", () => {
    const { rerender } = render(<StyleSelector style={getDefaultToolStyles().text} />);
    for (const label of ["Text", "Fill", "Outline", "Thickness"])
      expect(screen.getByText(label)).toBeTruthy();
    for (const label of ["Fill", "Outline"])
      expect(screen.getByRole("button", { name: `${label}: None` })).toHaveAttribute(
        "aria-pressed",
        "true"
      );
    rerender(<StyleSelector style={{ fontSize: "18" }} />);
    expect(screen.getByRole("spinbutton")).toBeTruthy();
    for (const label of ["Text", "Fill", "Outline", "Thickness"])
      expect(screen.queryByText(label)).toBeNull();
  });
  it("is interactive and unannotated by default", () => {
    const { container } = render(<StyleSelector style={style} />);
    expect(container.querySelector("[data-disabled-reason]")).toBeNull();
    expect(container.querySelector("[aria-disabled]")).toBeNull();
  });

  it("dims the controls and carries the reason when blocked", () => {
    const { container } = render(<StyleSelector style={style} disabledReason="Locked" />);
    expect(
      container.querySelector("[data-disabled-reason]")?.getAttribute("data-disabled-reason")
    ).toBe("Locked");
    const dimmed = container.querySelector("[aria-disabled='true']");
    expect(dimmed?.className).toContain("pointer-events-none");
  });

  it("keeps the thickness section visible at 0 and offers No outline for shapes", () => {
    render(<StyleSelector style={{ ...style, strokeWidth: 0 }} />);
    expect(screen.getByText("Thickness")).toBeTruthy();
    expect(screen.getByRole("button", { name: "No outline" })).toBeTruthy();
  });

  it("does not offer No outline for a line style (no fill)", () => {
    render(<StyleSelector style={{ stroke: "#00ff00", strokeWidth: 8 }} />);
    expect(screen.getByText("Thickness")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "No outline" })).toBeNull();
  });

  it("sets 0 when No outline is chosen", () => {
    const onChange = vi.fn();
    render(<StyleSelector style={style} onChange={onChange} />);
    fireEvent.click(screen.getByRole("button", { name: "No outline" }));
    expect(onChange).toHaveBeenCalledWith({ ...style, strokeWidth: 0 });
  });
});

describe("StyleSelector text frame", () => {
  const text = getDefaultToolStyles().text;
  const swatchLabels = (section: string) =>
    Array.from(
      screen.getByText(section).parentElement?.querySelectorAll(".color-selector-item") ?? []
    ).map((el) => el.getAttribute("aria-label"));

  it("offers white for the text colour, Fill and Outline, and for shape paint", () => {
    const { unmount } = render(<StyleSelector style={text} />);
    for (const section of ["Text", "Fill", "Outline"])
      expect(swatchLabels(section)).toContain("#ffffff");
    unmount();
    render(<StyleSelector style={style} />);
    for (const section of ["Fill", "Outline"]) expect(swatchLabels(section)).toContain("#ffffff");
  });

  it("keeps all swatch grids the same, even size", () => {
    render(<StyleSelector style={text} />);
    const sizes = ["Text", "Fill", "Outline"].map((section) => swatchLabels(section).length);
    expect(new Set(sizes).size).toBe(1);
    expect(sizes[0] % 4).toBe(0);
  });

  it("disables Thickness with the reason while the text outline is None", () => {
    const onChange = vi.fn();
    const { container } = render(<StyleSelector style={text} onChange={onChange} />);
    expect(
      container.querySelector("[data-disabled-reason]")?.getAttribute("data-disabled-reason")
    ).toBe("Choose an outline color first");
    expect(screen.getByRole("button", { name: "Thinner" }).hasAttribute("disabled")).toBe(true);
    expect(screen.getByRole("button", { name: "Thicker" }).hasAttribute("disabled")).toBe(true);
    fireEvent.click(screen.getByRole("button", { name: "Thicker" }));
    fireEvent.keyDown(screen.getByRole("button", { name: "12 px" }), { key: "Enter" });
    expect(onChange).not.toHaveBeenCalled();
  });

  it("enables Thickness once the text has an outline colour", () => {
    const { container } = render(
      <StyleSelector style={{ ...text, textBorder: RED_HEX, textBorderWidth: 8 }} />
    );
    expect(container.querySelector("[data-disabled-reason]")).toBeNull();
    expect(screen.getByRole("button", { name: "Thicker" }).hasAttribute("disabled")).toBe(false);
  });

  it("does not disable the shape thickness row (No outline stays usable)", () => {
    const { container } = render(<StyleSelector style={{ ...style, strokeWidth: 0 }} />);
    expect(container.querySelector("[data-disabled-reason]")).toBeNull();
    expect(screen.getByRole("button", { name: "No outline" }).hasAttribute("disabled")).toBe(false);
    expect(screen.getByRole("button", { name: "No outline" }).getAttribute("aria-pressed")).toBe(
      "true"
    );
  });

  it("marks no swatch and presses None while Fill and Outline are None", () => {
    const { container } = render(<StyleSelector style={text} />);
    const fill = screen.getByText("Fill").parentElement as HTMLElement;
    expect(fill.querySelectorAll("[aria-pressed='true'].color-selector-item")).toHaveLength(0);
    expect(fill.querySelector("[data-cogs-stub='Icon']")).toBeNull();
    expect(screen.getByRole("button", { name: "Fill: None" }).getAttribute("aria-pressed")).toBe(
      "true"
    );
    expect(container.querySelectorAll("[aria-pressed='true'].color-selector-item")).toHaveLength(1);
  });

  it("rings the chosen Fill swatch and releases None, then None clears it again", () => {
    const onChange = vi.fn();
    const { rerender } = render(
      <StyleSelector
        style={{ ...text, textBackground: RED.alpha(0.4).string() }}
        onChange={onChange}
      />
    );
    const fill = screen.getByText("Fill").parentElement as HTMLElement;
    expect(
      Array.from(fill.querySelectorAll("[aria-pressed='true'].color-selector-item")).map((el) =>
        el.getAttribute("aria-label")
      )
    ).toEqual([RED_HEX]);
    expect(screen.getByRole("button", { name: "Fill: None" }).getAttribute("aria-pressed")).toBe(
      "false"
    );
    fireEvent.click(screen.getByRole("button", { name: "Fill: None" }));
    expect(onChange).toHaveBeenLastCalledWith(
      expect.objectContaining({ textBackground: "transparent" })
    );
    rerender(<StyleSelector style={{ ...text, textBackground: "transparent" }} />);
    expect(screen.getByRole("button", { name: "Fill: None" }).getAttribute("aria-pressed")).toBe(
      "true"
    );
  });

  it("picks white as the Fill from the swatch", () => {
    const onChange = vi.fn();
    render(<StyleSelector style={text} onChange={onChange} />);
    const fill = screen.getByText("Fill").parentElement as HTMLElement;
    fireEvent.click(fill.querySelector("[aria-label='#ffffff']") as HTMLElement);
    expect(onChange).toHaveBeenLastCalledWith(
      expect.objectContaining({ textBackground: expect.stringContaining("255, 255, 255") })
    );
  });
});

describe("StyleSelector layout", () => {
  it("fits the font size input into the popup (full-width input in a full-width cell)", () => {
    render(<StyleSelector style={{ fontSize: "18" }} />);
    const input = screen.getByRole("spinbutton");
    const cell = input.closest("main > div") as HTMLElement;
    expect(cell).toBeTruthy();
    expect(getComputedStyle(cell).width).toBe("100%");
    const wrapper = input.closest("div.w-full");
    expect(wrapper).toBeTruthy();
    expect(wrapper?.className).toContain("min-w-0");
    expect(input.className).not.toContain("mb-4");
  });

  it("gives every section the same wrapper so they line up", () => {
    render(<StyleSelector style={getDefaultToolStyles().text} />);
    const main = screen.getByText("Text").closest("main") as HTMLElement;
    expect(main.children.length).toBe(5);
    for (const section of Array.from(main.children))
      expect(getComputedStyle(section).width).toBe("100%");
  });

  it("keeps the side-by-side row layout", () => {
    const { container } = render(<StyleSelector layout="row" style={style} />);
    const main = container.querySelector("main") as HTMLElement;
    expect(getComputedStyle(main).flexDirection).toBe("row");
    expect(getComputedStyle(container.firstElementChild as HTMLElement).width).toBe("100%");
    for (const section of Array.from(main.children))
      expect(getComputedStyle(section).flexGrow).toBe("1");
  });
});
