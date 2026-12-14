import { describe, expect, it } from "vitest";

import { extractFileUrlDisplayDimensions, parseOrnateChild } from "./file-url-display-dimensions";

describe("parseOrnateChild", () => {
  it("returns null for nullish input", () => {
    expect(parseOrnateChild(null)).toBeNull();
    expect(parseOrnateChild(undefined)).toBeNull();
  });

  it("parses JSON string children", () => {
    expect(parseOrnateChild('{"className":"Image","attrs":{"width":10,"height":20}}')).toEqual({
      className: "Image",
      attrs: { width: 10, height: 20 },
    });
  });

  it("returns null for invalid JSON", () => {
    expect(parseOrnateChild("{not-json")).toBeNull();
  });

  it("returns null for non-object non-string input", () => {
    expect(parseOrnateChild(42)).toBeNull();
  });

  it("returns object children as-is", () => {
    const child = { className: "Rect", attrs: { width: 1, height: 2 } };
    expect(parseOrnateChild(child)).toBe(child);
  });
});

describe("extractFileUrlDisplayDimensions", () => {
  it("uses attrs width/height when present", () => {
    const result = extractFileUrlDisplayDimensions(
      { attrs: { id: "f1", width: 100, height: 50 } },
      2,
      3
    );
    expect(result).toEqual({ width: 200, height: 150, source: "attrs" });
  });

  it("uses attrs.image natural size when group attrs are zero", () => {
    const result = extractFileUrlDisplayDimensions(
      {
        attrs: { width: 0, height: 0, image: { width: 40, height: 20 } },
      },
      1,
      1
    );
    expect(result).toEqual({ width: 40, height: 20, source: "attrs.image" });
  });

  it("prefers largest Image child dimensions", () => {
    const result = extractFileUrlDisplayDimensions(
      {
        attrs: { id: "f2", width: 0, height: 0 },
        children: [
          JSON.stringify({ className: "Image", attrs: { width: 10, height: 10 } }),
          JSON.stringify({ className: "Image", attrs: { width: 30, height: 15 } }),
        ],
      },
      1,
      1
    );
    expect(result).toEqual({ width: 30, height: 15, source: "child:Image" });
  });

  it("falls back to non-Image child when no Image child exists", () => {
    const result = extractFileUrlDisplayDimensions(
      {
        attrs: {},
        children: [JSON.stringify({ className: "Rect", attrs: { width: 12, height: 8 } })],
      },
      1,
      1
    );
    expect(result).toEqual({ width: 12, height: 8, source: "child:Rect" });
  });

  it("returns none when no dimensions are available", () => {
    expect(
      extractFileUrlDisplayDimensions({ attrs: { width: 0, height: 0 }, children: [] }, 1, 1)
    ).toEqual({ width: 0, height: 0, source: "none" });
  });

  it("logs debug output when logPrefix is provided", () => {
    expect(
      extractFileUrlDisplayDimensions(
        {
          attrs: { id: "f3", width: 0, height: 0 },
          children: [JSON.stringify({ className: "Image", attrs: { width: 5, height: 5 } })],
        },
        1,
        1,
        "test"
      ).source
    ).toBe("child:Image");

    expect(
      extractFileUrlDisplayDimensions(
        {
          attrs: { id: "f4", width: 0, height: 0 },
          children: [JSON.stringify({ className: "Rect", attrs: { width: 5, height: 5 } })],
        },
        1,
        1,
        "test"
      ).source
    ).toBe("child:Rect");

    expect(
      extractFileUrlDisplayDimensions(
        { attrs: { id: "f5", width: 0, height: 0 }, children: [] },
        1,
        1,
        "test"
      ).source
    ).toBe("none");
  });

  it("returns none when scaled attrs width is zero", () => {
    const result = extractFileUrlDisplayDimensions(
      { attrs: { width: 100, height: 50 }, children: [] },
      0,
      1
    );
    expect(result).toEqual({ width: 0, height: 0, source: "none" });
  });

  it("prefers largest portrait or landscape image child by area", () => {
    const portrait = extractFileUrlDisplayDimensions(
      {
        attrs: { width: 0, height: 0 },
        children: [
          JSON.stringify({ className: "Image", attrs: { width: 30, height: 60 } }),
          JSON.stringify({ className: "Image", attrs: { width: 50, height: 40 } }),
        ],
      },
      1,
      1
    );
    expect(portrait).toEqual({ width: 50, height: 40, source: "child:Image" });

    const landscape = extractFileUrlDisplayDimensions(
      {
        attrs: { width: 0, height: 0 },
        children: [
          JSON.stringify({ className: "Image", attrs: { width: 80, height: 20 } }),
          JSON.stringify({ className: "Image", attrs: { width: 40, height: 40 } }),
        ],
      },
      1,
      1
    );
    expect(landscape).toEqual({ width: 80, height: 20, source: "child:Image" });
  });

  it("returns none when scaled height is zero", () => {
    const result = extractFileUrlDisplayDimensions(
      { attrs: { width: 100, height: 50 }, children: [] },
      1,
      0
    );
    expect(result).toEqual({ width: 0, height: 0, source: "none" });
  });

  it("uses attrs dimensions for portrait layout when width is smaller than height", () => {
    const result = extractFileUrlDisplayDimensions(
      { attrs: { width: 40, height: 120 }, children: [] },
      1,
      1
    );
    expect(result.width).toBeLessThan(result.height);
    expect(result.source).toBe("attrs");
  });

  it("returns none when scaled width is zero", () => {
    const result = extractFileUrlDisplayDimensions(
      { attrs: { width: 100, height: 50 }, children: [] },
      0,
      1
    );
    expect(result).toEqual({ width: 0, height: 0, source: "none" });
  });

  it("skips children with zero width or height", () => {
    const result = extractFileUrlDisplayDimensions(
      {
        attrs: { width: 0, height: 0 },
        children: [
          JSON.stringify({ className: "Rect", attrs: { width: 0, height: 10 } }),
          JSON.stringify({ className: "Rect", attrs: { width: 10, height: 0 } }),
        ],
      },
      1,
      1
    );
    expect(result).toEqual({ width: 0, height: 0, source: "none" });
  });
});
