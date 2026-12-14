import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { FontSizeInput, parseFontSize } from "./font-size-input";

describe("parseFontSize", () => {
  it.each([
    ["18", 18],
    ["7.5", 7.5],
    [" 24 ", 24],
    ["1", 1],
    ["400", 400],
  ])("accepts %j", (value, expected) => {
    expect(parseFontSize(value)).toBe(expected);
  });

  it.each(["", "  ", "0", "-3", "abc", "401", "1e9", "NaN", "Infinity"])("rejects %j", (value) => {
    expect(parseFontSize(value)).toBeUndefined();
  });
});

describe("FontSizeInput", () => {
  const input = () => screen.getByRole("spinbutton") as HTMLInputElement;

  it("fills the width of its cell", () => {
    render(<FontSizeInput value="18" onChange={vi.fn()} />);
    expect(input().closest("div.w-full")).toBeTruthy();
    expect(input().min).toBe("1");
    expect(input().max).toBe("400");
  });

  it("reports valid sizes as strings", () => {
    const onChange = vi.fn();
    render(<FontSizeInput value="18" onChange={onChange} />);
    fireEvent.change(input(), { target: { value: "24" } });
    expect(onChange).toHaveBeenLastCalledWith("24");
  });

  it("does not report an empty, zero or out-of-range entry, and restores the size on blur", () => {
    const onChange = vi.fn();
    render(<FontSizeInput value="18" onChange={onChange} />);
    fireEvent.change(input(), { target: { value: "" } });
    expect(input().value).toBe("");
    fireEvent.change(input(), { target: { value: "0" } });
    fireEvent.change(input(), { target: { value: "9999" } });
    expect(onChange).not.toHaveBeenCalled();
    fireEvent.blur(input());
    expect(input().value).toBe("18");
  });

  it("follows the value when the selection changes", () => {
    const { rerender } = render(<FontSizeInput value="18" onChange={vi.fn()} />);
    rerender(<FontSizeInput value="32" onChange={vi.fn()} />);
    expect(input().value).toBe("32");
  });
});
