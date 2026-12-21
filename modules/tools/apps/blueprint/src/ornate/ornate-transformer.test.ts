import { createMockOrnateViewer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { OrnateTransformer } from "./ornate-transformer";

describe("OrnateTransformer", () => {
  beforeEach(() => vi.clearAllMocks());

  it("initializes hidden and shows/hides based on selectable nodes", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);
    expect(transformer.visible()).toBe(false);

    const rect = new Konva.Rect({ id: "sel-1", type: "RECT", width: 50, height: 50 });
    mainLayer.add(rect);
    transformer.setSelectedNodes([rect] as never);
    expect(transformer.nodes()).toContain(rect);
    expect(transformer.visible()).toBe(true);

    transformer.setSelectedNodes([]);
    expect(transformer.visible()).toBe(false);
    transformer.destroy();
  });

  it("hides top/bottom anchors for text-only selection and keeps all 8 for mixed", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const text = new Konva.Text({ id: "txt-1", type: "TEXT", text: "Pump" });
    const rect = new Konva.Rect({ id: "rect-1", type: "RECT", width: 50, height: 50 });
    mainLayer.add(text, rect);

    transformer.setSelectedNodes([text] as never);
    expect(transformer.enabledAnchors()).not.toContain("top-center");
    expect(transformer.enabledAnchors()).toContain("middle-right");

    transformer.setSelectedNodes([text, rect] as never);
    expect(transformer.enabledAnchors()).toHaveLength(8);
    transformer.destroy();
  });
});
