import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { PRESET_COLORS, SWATCH_COLORS } from "../../../utils/colors";
import { ColorPicker } from "./color-picker";

const RED = PRESET_COLORS[9] as (typeof PRESET_COLORS)[number];
const RED_HEX = RED.hex().toLowerCase();

const swatches = (container: HTMLElement) =>
  Array.from(container.querySelectorAll<HTMLElement>(".color-selector-item"));
const pressed = (container: HTMLElement) =>
  swatches(container).filter((el) => el.getAttribute("aria-pressed") === "true");

describe("ColorPicker", () => {
  it.each(["transparent", "", "none", "not-a-colour", "  TRANSPARENT "])(
    "renders without throwing for %j",
    (color) => {
      expect(() => render(<ColorPicker color={color} onColorChange={vi.fn()} />)).not.toThrow();
    }
  );

  it("renders for a normal rgba colour", () => {
    expect(() =>
      render(<ColorPicker color="rgba(10, 20, 30, 0.5)" onColorChange={vi.fn()} />)
    ).not.toThrow();
  });

  it("offers the style menu palette by default, so every color menu shows the same swatches", () => {
    const { container } = render(<ColorPicker color={RED_HEX} onColorChange={vi.fn()} />);
    expect(swatches(container).map((el) => el.getAttribute("aria-label"))).toEqual(
      SWATCH_COLORS.map((c) => c.hex().toLowerCase())
    );
  });

  it("offers a white swatch, in an even grid, when given the palette with white", () => {
    const { container } = render(
      <ColorPicker color={RED_HEX} palette={SWATCH_COLORS} onColorChange={vi.fn()} />
    );
    expect(swatches(container)).toHaveLength(SWATCH_COLORS.length);
    expect(swatches(container).length % 4).toBe(0);
    expect(screen.getByRole("button", { name: "#ffffff" })).toBeTruthy();
  });

  it("gives the white swatch a border and picking it keeps the current opacity", () => {
    const onChange = vi.fn();
    render(
      <ColorPicker
        color={RED.alpha(0.5).string()}
        palette={SWATCH_COLORS}
        onColorChange={onChange}
      />
    );
    const white = screen.getByRole("button", { name: "#ffffff" });
    expect(getComputedStyle(white).borderStyle).toBe("solid");
    expect(getComputedStyle(white).borderWidth).toBe("1px");
    fireEvent.click(white);
    expect(onChange).toHaveBeenCalledWith(expect.stringContaining("255, 255, 255"));
  });

  it("rings the selected swatch and uses a dark checkmark on light ones", () => {
    const { container, rerender } = render(
      <ColorPicker color="#ffffff" palette={SWATCH_COLORS} onColorChange={vi.fn()} />
    );
    expect(pressed(container)).toHaveLength(1);
    expect(pressed(container)[0]?.getAttribute("aria-label")).toBe("#ffffff");
    expect(pressed(container)[0]?.classList.contains("light")).toBe(true);
    expect(pressed(container)[0]?.querySelector("[data-cogs-stub='Icon']")).toBeTruthy();
    expect(getComputedStyle(pressed(container)[0] as HTMLElement).boxShadow).toContain("0 0 0 4px");

    rerender(<ColorPicker color="#1a1a1a" palette={SWATCH_COLORS} onColorChange={vi.fn()} />);
    expect(pressed(container)[0]?.classList.contains("light")).toBe(false);
  });

  it("still marks the swatch when the colour is partly transparent", () => {
    const { container } = render(
      <ColorPicker color={RED.alpha(0.4).string()} onColorChange={vi.fn()} />
    );
    expect(pressed(container).map((el) => el.getAttribute("aria-label"))).toEqual([RED_HEX]);
  });

  it.each(["transparent", "rgba(248, 194, 45, 0)", ""])(
    "marks no swatch while the colour is fully transparent (%j)",
    (color) => {
      const { container } = render(<ColorPicker color={color} onColorChange={vi.fn()} />);
      expect(pressed(container)).toHaveLength(0);
      expect(container.querySelector("[data-cogs-stub='Icon']")).toBeNull();
    }
  );

  it("shows None pressed only while transparent, and sets it on click", () => {
    const onSelect = vi.fn();
    const none = { label: "Fill: None", onSelect };
    const { rerender } = render(
      <ColorPicker color="transparent" none={none} onColorChange={vi.fn()} />
    );
    const button = screen.getByRole("button", { name: "Fill: None" });
    expect(button.getAttribute("aria-pressed")).toBe("true");
    fireEvent.click(button);
    expect(onSelect).toHaveBeenCalledTimes(1);

    rerender(<ColorPicker color={RED_HEX} none={none} onColorChange={vi.fn()} />);
    expect(screen.getByRole("button", { name: "Fill: None" }).getAttribute("aria-pressed")).toBe(
      "false"
    );
  });

  it("brings a transparent colour back opaque when opaqueFromNone", () => {
    const onChange = vi.fn();
    render(<ColorPicker color="transparent" opaqueFromNone onColorChange={onChange} />);
    fireEvent.click(screen.getByRole("button", { name: RED_HEX }));
    expect(onChange).toHaveBeenCalledWith(RED.alpha(1).string());
  });

  it("keeps the opacity slider free of inline styles", () => {
    const { container } = render(<ColorPicker color={RED_HEX} onColorChange={vi.fn()} />);
    const slider = container.querySelector("[data-cogs-stub='RangeSlider']");
    expect(slider?.parentElement?.getAttribute("style")).toBeNull();
    expect(slider?.parentElement?.className).toContain("px-2");
  });
});
