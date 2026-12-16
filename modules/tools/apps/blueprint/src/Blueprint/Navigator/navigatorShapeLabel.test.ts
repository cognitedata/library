import { TEXT_RICH_HTML_ATTR } from "@/ornate/tools/text-tool/textRichHtml";
import type { Shape } from "konva/lib/Shape";
import { describe, expect, it } from "vitest";
import { getGenericNavigatorShapeLabel } from "./navigatorShapeLabel";

function mockShape(
  attrs: Record<string, unknown>,
  className = "Rect",
  getClassName?: () => string
): Shape {
  return {
    attrs,
    getClassName: getClassName ?? (() => className),
  } as unknown as Shape;
}

describe("getGenericNavigatorShapeLabel", () => {
  it("uses plain text for TEXT shapes", () => {
    expect(
      getGenericNavigatorShapeLabel(mockShape({ type: "TEXT", text: "  Hello   world  " }, "Text"))
    ).toBe("Hello world");
  });

  it("falls back to rich html text for TEXT shapes", () => {
    expect(
      getGenericNavigatorShapeLabel(
        mockShape({ type: "TEXT", text: "   ", [TEXT_RICH_HTML_ATTR]: "<b>Pump</b> label" }, "Text")
      )
    ).toBe("Pump label");
  });

  it("returns Text label when text content is empty", () => {
    expect(getGenericNavigatorShapeLabel(mockShape({ name: "text", text: "  " }, "Text"))).toBe(
      "Text"
    );
  });

  it("maps ornate shape types to friendly labels", () => {
    expect(getGenericNavigatorShapeLabel(mockShape({ type: "RECT" }))).toBe("Rectangle");
    expect(getGenericNavigatorShapeLabel(mockShape({ type: "FILE_URL" }))).toBe("Document");
  });

  it("falls back to Konva class name when ornate type is unknown", () => {
    expect(getGenericNavigatorShapeLabel(mockShape({}, "Circle"))).toBe("Circle");
  });

  it("truncates long unknown type strings", () => {
    const longType = "VERY_LONG_CUSTOM_SHAPE_TYPE";
    expect(
      getGenericNavigatorShapeLabel(mockShape({ type: longType }, "", () => "UnknownKonvaClass"))
    ).toBe("VERY_LONG_CUSTOM_SH…");
  });

  it("returns Shape when no type or class label is available", () => {
    expect(
      getGenericNavigatorShapeLabel({
        attrs: {},
        getClassName: undefined,
      } as unknown as Shape)
    ).toBe("Shape");
  });

  it("treats name=text as a text shape without type", () => {
    expect(
      getGenericNavigatorShapeLabel(mockShape({ name: "text", text: "  Label text  " }, "Text"))
    ).toBe("Label text");
  });

  it("returns short custom type without truncation", () => {
    expect(
      getGenericNavigatorShapeLabel(mockShape({ type: "CUSTOM" }, "", () => "UnknownKonvaClass"))
    ).toBe("CUSTOM");
  });

  it("maps additional ornate and konva labels", () => {
    expect(getGenericNavigatorShapeLabel(mockShape({ type: "CIRCLE" }))).toBe("Circle");
    expect(getGenericNavigatorShapeLabel(mockShape({}, "Path"))).toBe("Path");
    expect(getGenericNavigatorShapeLabel(mockShape({}, "Group"))).toBe("Group");
  });

  it("truncates long plain text labels", () => {
    const longText = "A".repeat(60);
    expect(
      getGenericNavigatorShapeLabel(mockShape({ type: "TEXT", text: longText }, "Text"))
    ).toHaveLength(48);
    expect(
      getGenericNavigatorShapeLabel(mockShape({ type: "TEXT", text: longText }, "Text"))
    ).toMatch(/…$/);
  });

  it("ignores non-string text attrs and falls back to type label", () => {
    expect(
      getGenericNavigatorShapeLabel(
        mockShape({ type: "TEXT", text: 123 as unknown as string }, "Text")
      )
    ).toBe("Text");
  });

  it("maps LINE and IMAGE ornate types", () => {
    expect(getGenericNavigatorShapeLabel(mockShape({ type: "LINE" }))).toBe("Line");
    expect(getGenericNavigatorShapeLabel(mockShape({ type: "IMAGE" }))).toBe("Image");
  });
});
