import Konva from "konva";
import { describe, expect, it } from "vitest";

import {
  MIN_TEXT_FONT_SIZE,
  applyTextResize,
  bakeTextScale,
  effectiveFontSize,
  roundTextFontSize,
  textSizeForZoom,
} from "./text-resize";

const text = () => new Konva.Text({ text: "Pump P-101", fontSize: 18, width: 100 });

describe("text resize", () => {
  it("a corner resize scales the font and the width, and leaves no scale", () => {
    const node = text();
    node.scale({ x: 2, y: 2 });
    applyTextResize(node, "bottom-right");
    expect(node.fontSize()).toBe(36);
    expect(node.width()).toBe(200);
    expect(node.scaleX()).toBe(1);
    expect(node.scaleY()).toBe(1);
  });

  it("a side resize changes only the wrap width", () => {
    const node = text();
    node.scaleX(1.5);
    applyTextResize(node, "middle-right");
    expect(node.fontSize()).toBe(18);
    expect(node.width()).toBe(150);
    expect(node.scaleX()).toBe(1);
  });

  describe("framed text", () => {
    /** Konva text with a frame: the box the transformer measures is wider than the wrap width. */
    class Framed extends Konva.Text {
      override getSelfRect() {
        const pad = 12;
        return { x: -pad, y: -pad, width: this.width() + pad * 2, height: this.height() + pad * 2 };
      }
    }
    const framed = () => new Framed({ text: "Pump P-101", fontSize: 18, width: 100 });

    it("a side handle moves the box edge exactly as far as the pointer", () => {
      const node = framed();
      const before = node.getSelfRect().width;
      node.scaleX((before + 50) / before);
      applyTextResize(node, "middle-right");
      expect(node.getSelfRect().width).toBeCloseTo(before + 50, 9);
      expect(node.scaleX()).toBe(1);
    });

    it("a corner handle keeps the box in step with the scale", () => {
      const node = framed();
      const before = node.getSelfRect().width;
      node.scale({ x: 1.5, y: 1.5 });
      applyTextResize(node, "bottom-right");
      expect(node.fontSize()).toBe(27);
      expect(node.getSelfRect().width).toBeCloseTo(before * 1.5, 9);
    });
  });

  it("a top or bottom handle can't stretch the text", () => {
    const node = text();
    node.scaleY(3);
    applyTextResize(node, "bottom-center");
    expect(node.fontSize()).toBe(18);
    expect(node.scaleY()).toBe(1);
  });

  it("shows and bakes the size of older text that still has a scale", () => {
    const node = text();
    node.scale({ x: 2, y: 2 });
    expect(effectiveFontSize(node)).toBe(36);
    bakeTextScale(node);
    expect(node.fontSize()).toBe(36);
    expect(node.width()).toBe(200);
    expect(node.scaleY()).toBe(1);
  });

  it("new text reads at the style size on screen, whatever the zoom", () => {
    expect(textSizeForZoom(18, 1)).toBe(18);
    expect(textSizeForZoom(18, 0.25)).toBe(72);
    expect(textSizeForZoom(18, 4)).toBe(8);
    expect(textSizeForZoom(18, 0.01)).toBe(1800);
  });

  it("does not cap a large remembered size", () => {
    expect(textSizeForZoom(1000, 1)).toBe(1000);
  });

  it("a corner resize follows the horizontal scale, so a re-wrap can't shrink the font", () => {
    const node = text();
    node.scale({ x: 2, y: 1 });
    applyTextResize(node, "bottom-right");
    expect(node.fontSize()).toBe(36);
    expect(node.width()).toBe(200);
  });

  it("never shrinks the font below the minimum", () => {
    const node = text();
    node.scale({ x: 0.01, y: 0.01 });
    applyTextResize(node, "bottom-right");
    expect(node.fontSize()).toBe(MIN_TEXT_FONT_SIZE);
    expect(node.width()).toBeCloseTo(100 * (MIN_TEXT_FONT_SIZE / 18));
  });

  it("keeps auto-width text auto-width on a corner resize", () => {
    const node = new Konva.Text({ text: "Pump", fontSize: 18 });
    node.scale({ x: 2, y: 2 });
    applyTextResize(node, "top-left");
    expect(node.fontSize()).toBe(36);
    expect(node.attrs.width).toBeUndefined();
  });

  it("never leaves text mirrored", () => {
    const node = text();
    node.scale({ x: -2, y: -2 });
    applyTextResize(node, "top-left");
    expect(node.scaleX()).toBe(1);
    expect(node.scaleY()).toBe(1);
    expect(node.fontSize()).toBe(36);
  });

  it("rounding the font adjusts a fixed width by the same ratio", () => {
    const node = text();
    node.setAttrs({ fontSize: 20.5, width: 100 });
    roundTextFontSize(node);
    expect(node.fontSize()).toBe(21);
    expect(node.width()).toBeCloseTo(100 * (21 / 20.5));
  });

  it("rounding leaves auto width alone", () => {
    const node = new Konva.Text({ text: "Pump", fontSize: 20.4 });
    roundTextFontSize(node);
    expect(node.fontSize()).toBe(20);
    expect(node.attrs.width).toBeUndefined();
  });
});
