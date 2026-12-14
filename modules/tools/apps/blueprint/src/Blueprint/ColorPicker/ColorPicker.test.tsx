import { SWATCH_COLORS } from "@/ornate/utils/colors";
import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import ColorPicker from "./ColorPicker";

// External telemetry library; stubbed to prevent analytics calls and avoid building its provider context.
vi.mock("@cognite/metrics", () => ({
  useMetrics: () => ({ track: vi.fn() }),
}));

describe("ColorPicker", () => {
  it("renders preset color buttons and calls onColorChange when a color is clicked", () => {
    const onColorChange = vi.fn();
    render(<ColorPicker color="#6E85FC" onColorChange={onColorChange} />);

    const colorButtons = screen.getAllByRole("button");
    expect(colorButtons.length).toBe(SWATCH_COLORS.length);

    fireEvent.click(colorButtons[1]!);
    expect(onColorChange).toHaveBeenCalledTimes(1);
    expect(typeof onColorChange.mock.calls[0]![0]).toBe("string");
  });
});
