import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import {
  ThicknessSlider,
  getDotDiameter,
  getThicknessOptions,
  stepThickness,
} from "./thickness-slider";

describe("getThicknessOptions", () => {
  it("offers 3 px (the annotation outline) to lines and to shapes", () => {
    expect(getThicknessOptions(false)).toEqual([3, 8, 12, 16, 20, 24]);
    expect(getThicknessOptions(true)).toEqual([0, 3, 8, 12, 16, 20, 24]);
  });
});

describe("stepThickness", () => {
  const options = getThicknessOptions(false);

  it("moves to the neighbouring option", () => {
    expect(stepThickness(options, 12, "thinner")).toBe(8);
    expect(stepThickness(options, 12, "thicker")).toBe(16);
    expect(stepThickness(options, 8, "thinner")).toBe(3);
    expect(stepThickness(options, 3, "thicker")).toBe(8);
  });

  it("has nothing past the ends", () => {
    expect(stepThickness(options, 3, "thinner")).toBeUndefined();
    expect(stepThickness(options, 24, "thicker")).toBeUndefined();
  });

  it("moves an off-list value to the nearest option in that direction", () => {
    expect(stepThickness(options, 10, "thinner")).toBe(8);
    expect(stepThickness(options, 10, "thicker")).toBe(12);
    expect(stepThickness(options, 30, "thinner")).toBe(24);
    expect(stepThickness(options, 2, "thinner")).toBeUndefined();
    expect(stepThickness(options, 2, "thicker")).toBe(3);
    expect(stepThickness(options, 5, "thinner")).toBe(3);
  });

  it("offers None (0) only when allowed", () => {
    expect(getThicknessOptions(true)[0]).toBe(0);
    expect(getThicknessOptions(false)).not.toContain(0);
    expect(stepThickness(getThicknessOptions(true), 3, "thinner")).toBe(0);
    expect(stepThickness(getThicknessOptions(true), 0, "thinner")).toBeUndefined();
  });
});

describe("ThicknessSlider", () => {
  const minus = () => screen.getByRole("button", { name: "Thinner" });
  const plus = () => screen.getByRole("button", { name: "Thicker" });

  it("disables thinner at the minimum and thicker at 24", () => {
    const onChange = vi.fn();
    const { rerender } = render(
      <ThicknessSlider thickness={3} onThicknessChange={onChange} color="red" />
    );
    expect(minus().hasAttribute("disabled")).toBe(true);
    fireEvent.click(minus());
    expect(onChange).not.toHaveBeenCalled();

    rerender(<ThicknessSlider thickness={24} onThicknessChange={onChange} color="red" />);
    expect(plus().hasAttribute("disabled")).toBe(true);
    fireEvent.click(plus());
    expect(onChange).not.toHaveBeenCalled();
  });

  it("steps from 8 down to the 3 px option", () => {
    const onChange = vi.fn();
    render(<ThicknessSlider thickness={8} onThicknessChange={onChange} color="red" />);
    expect(minus().hasAttribute("disabled")).toBe(false);
    fireEvent.click(minus());
    expect(onChange).toHaveBeenLastCalledWith(3);
  });

  it("steps an off-list width to its neighbour", () => {
    const onChange = vi.fn();
    render(<ThicknessSlider thickness={10} onThicknessChange={onChange} color="red" />);
    fireEvent.click(plus());
    expect(onChange).toHaveBeenLastCalledWith(12);
    fireEvent.click(minus());
    expect(onChange).toHaveBeenLastCalledWith(8);
  });

  it("sets 0 through the No outline option for shapes", () => {
    const onChange = vi.fn();
    render(<ThicknessSlider thickness={8} onThicknessChange={onChange} color="red" allowNone />);
    fireEvent.click(screen.getByRole("button", { name: "No outline" }));
    expect(onChange).toHaveBeenCalledWith(0);
  });

  it("does not offer No outline for lines", () => {
    render(<ThicknessSlider thickness={8} onThicknessChange={vi.fn()} color="red" />);
    expect(screen.queryByRole("button", { name: "No outline" })).toBeNull();
  });
});

describe("dot sizes", () => {
  it("grow evenly from 8 to 20 px whatever the stored width", () => {
    const sizes = getThicknessOptions(false).map(getDotDiameter);
    expect(sizes).toEqual([8, 10, 13, 15, 18, 20]);
    expect(sizes[0]).toBe(8);
    expect(sizes[sizes.length - 1]).toBe(20);
    const steps = sizes.slice(1).map((size, i) => size - (sizes[i] as number));
    expect(Math.max(...steps) - Math.min(...steps)).toBeLessThanOrEqual(1);
  });

  it("draws each dot at its compressed size, not at the stored width", () => {
    render(<ThicknessSlider thickness={8} onThicknessChange={vi.fn()} color="red" />);
    const dots = screen.getAllByRole("button", { name: /^\d+ px$/ });
    expect(dots.map((dot) => getComputedStyle(dot).width)).toEqual([
      "8px",
      "10px",
      "13px",
      "15px",
      "18px",
      "20px",
    ]);
    expect(getComputedStyle(dots[5] as HTMLElement).boxSizing).toBe("border-box");
  });

  it("puts every control in an equal-width cell so spacing is even", () => {
    const { container } = render(
      <ThicknessSlider thickness={8} onThicknessChange={vi.fn()} color="red" allowNone />
    );
    const wrapper = container.firstElementChild as HTMLElement;
    expect(wrapper.children).toHaveLength(getThicknessOptions(true).length + 2);
    for (const cell of Array.from(wrapper.children)) {
      expect(getComputedStyle(cell).flexGrow).toBe("1");
      expect(getComputedStyle(cell).justifyContent).toBe("center");
    }
  });

  it("marks the selected dot", () => {
    render(<ThicknessSlider thickness={12} onThicknessChange={vi.fn()} color="red" />);
    expect(screen.getByRole("button", { name: "12 px" }).getAttribute("aria-pressed")).toBe("true");
    expect(screen.getByRole("button", { name: "8 px" }).getAttribute("aria-pressed")).toBe("false");
  });
});

describe("disabled ThicknessSlider", () => {
  it("ignores every control", () => {
    const onChange = vi.fn();
    render(
      <ThicknessSlider thickness={8} onThicknessChange={onChange} color="grey" allowNone disabled />
    );
    expect(minusButton().hasAttribute("disabled")).toBe(true);
    expect(plusButton().hasAttribute("disabled")).toBe(true);
    expect(screen.getByRole("button", { name: "No outline" }).hasAttribute("disabled")).toBe(true);
    expect(screen.getByRole("button", { name: "12 px" }).getAttribute("tabindex")).toBe("-1");
    fireEvent.click(minusButton());
    fireEvent.click(plusButton());
    expect(onChange).not.toHaveBeenCalled();
  });
});

const minusButton = () => screen.getByRole("button", { name: "Thinner" });
const plusButton = () => screen.getByRole("button", { name: "Thicker" });
