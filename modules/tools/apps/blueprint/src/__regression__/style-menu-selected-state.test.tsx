import { render, screen } from "@testing-library/react";
import chroma from "chroma-js";
import { describe, expect, it } from "vitest";

import { ColorPicker } from "@/ornate/react/components/color-picker/color-picker";
import { StyleSelector } from "@/ornate/react/components/style-selector/style-selector";
import { PRESET_COLORS, getDefaultToolStyles } from "@/ornate/utils/colors";

const RED = PRESET_COLORS[9] as (typeof PRESET_COLORS)[number];
const marked = (container: HTMLElement) =>
  Array.from(container.querySelectorAll("[aria-pressed='true'].color-selector-item"));

describe("style menu selected state", () => {
  it("marks a preset swatch even when its colour is translucent", () => {
    // chroma's default hex() appends the alpha digits, so comparing it with the 6-digit preset
    // hex never matched a translucent fill and no swatch was marked.
    expect(chroma("rgba(239, 68, 68, 0.4)").hex()).toHaveLength(9);
    const { container } = render(
      <ColorPicker color={RED.alpha(0.4).string()} onColorChange={() => {}} />
    );
    expect(marked(container)).toHaveLength(1);
  });

  it("marks no swatch (no stray yellow checkmark) while the colour is None", () => {
    const { container } = render(
      <ColorPicker color="transparent" opaqueFromNone onColorChange={() => {}} />
    );
    expect(marked(container)).toHaveLength(0);
  });

  it("does not let a text frame without an outline edit its outline width", () => {
    render(<StyleSelector style={getDefaultToolStyles().text} />);
    expect(screen.getByRole("button", { name: "Thicker" }).hasAttribute("disabled")).toBe(true);
    expect(screen.getByRole("button", { name: "Thinner" }).hasAttribute("disabled")).toBe(true);
  });
});
