import { describe, expect, it } from "vitest";

import type { OrnateShapeObject } from "@/ornate/ornate";

import {
  classifySaveError,
  countShapesRemovedSince,
  describeSaveError,
  partitionSaveableShapes,
  sanitizeShapesForSave,
  saveRetryDelayMs,
  shapesSignature,
} from "./save-robustness";

describe("shapesSignature", () => {
  it("matches for a live export and its sanitized saved copy", () => {
    const live = [
      {
        className: "Rect",
        attrs: { id: "r1", x: Number.NaN, width: Number.POSITIVE_INFINITY, cb: () => 1 },
        children: [],
        list: [1, () => 2],
      },
    ] as unknown as OrnateShapeObject[];
    const saved = sanitizeShapesForSave(live).shapes;
    expect(saved).not.toBe(live);
    expect(shapesSignature(saved)).toBe(shapesSignature(live));
  });

  it("never throws on data JSON can't hold", () => {
    const cyclic: Record<string, unknown> = { id: "c" };
    cyclic.self = cyclic;
    expect(() => shapesSignature([{ attrs: cyclic, big: BigInt(1) }])).not.toThrow();
  });

  it("matches a live export with a broken size and its repaired saved copy", () => {
    const live = [
      shape({ id: "flat", type: "RECT", width: 328, height: Number.NaN }),
      shape({ id: "zero", type: "RECT", width: 0, height: 20 }),
      shape({ id: "t", type: "TEXT", text: "Hi", width: Number.POSITIVE_INFINITY }),
      shape({ id: "g", type: "GROUP" }, [shape({ id: "c", type: "RECT", width: 0, height: 5 })]),
    ];
    const saved = sanitizeShapesForSave(live).shapes;
    expect(shapesSignature(saved)).toBe(shapesSignature(live));
    // An older save that stored the NaN as 0 matches the shape as it loads now (repaired).
    const olderSave = [shape({ id: "flat", type: "RECT", width: 328, height: 0 })];
    const loaded = [shape({ id: "flat", type: "RECT", width: 328, height: 1 })];
    expect(shapesSignature(olderSave)).toBe(shapesSignature(loaded));
  });

  it("treats only a shape's own attrs as sizes", () => {
    const nested = shape({
      id: "m",
      type: "RECT",
      width: 10,
      height: 10,
      meta: { type: "RECT", width: 0 },
    });
    expect(shapesSignature([nested])).toContain('"meta":{"type":"RECT","width":0}');
    expect(sanitizeShapesForSave([nested]).shapes[0]).toBe(nested);
  });
});

const shape = (attrs: Record<string, unknown>, children: OrnateShapeObject[] = []) =>
  ({ attrs, className: "Rect", children }) as unknown as OrnateShapeObject;

describe("save robustness", () => {
  it("classifies errors: retry network trouble, stop on lost access", () => {
    expect(classifySaveError({ status: 429 })).toBe("transient");
    expect(classifySaveError({ status: 503 })).toBe("transient");
    expect(classifySaveError(new TypeError("Failed to fetch"))).toBe("transient");
    expect(classifySaveError({ status: 403 })).toBe("forbidden");
    expect(classifySaveError(new Error("Validation failed"))).toBe("other");
    expect(describeSaveError({ status: 403 })).toBe(
      "You no longer have edit access to this blueprint"
    );
  });

  it("backs off 2 s, 5 s, 15 s, then every 30 s", () => {
    expect([0, 1, 2, 3, 9].map(saveRetryDelayMs)).toEqual([2000, 5000, 15000, 30000, 30000]);
  });

  it("cleans functions and NaN without touching ids, and keeps clean shapes as they are", () => {
    const clean = shape({ id: "a", x: 1 });
    const dirty = shape({
      id: "b",
      x: Number.NaN,
      width: Number.POSITIVE_INFINITY,
      onLoadListeners: [() => undefined],
      getURLFunc: () => undefined,
      gone: undefined,
    });
    const nested = shape({ id: "g" }, [shape({ id: "c", y: Number.NaN })]);
    const result = sanitizeShapesForSave([clean, dirty, nested]);

    expect(result.shapes[0]).toBe(clean);
    expect(result.shapes[1].attrs).toEqual({ id: "b", x: 0, width: 0, onLoadListeners: [] });
    expect(result.shapes[2].children?.[0].attrs).toEqual({ id: "c", y: 0 });
    expect(result.fixes).toBe(5);
    expect(sanitizeShapesForSave([clean]).shapes).toEqual([clean]);
  });

  it("repairs sizes that would leave a shape invisible and leaves valid shapes untouched", () => {
    const valid = shape({ id: "ok", type: "RECT", width: 328, height: 8 });
    const flipped = shape({ id: "neg", type: "RECT", width: -40, height: 10 });
    const doc = shape({ id: "doc", type: "FILE_URL", width: 0, height: 0 });
    const flat = shape({ id: "flat", type: "RECT", width: 328, height: 0 });
    const lost = shape({ id: "lost", type: "RECT", width: Number.NaN, height: 20 });
    const text = shape({ id: "t", type: "TEXT", text: "Hi", width: 0 });
    const result = sanitizeShapesForSave([valid, flipped, doc, flat, lost, text]);

    expect(result.shapes[0]).toBe(valid);
    expect(result.shapes[1]).toBe(flipped);
    expect(result.shapes[2]).toBe(doc);
    expect(result.shapes[3].attrs).toEqual({ id: "flat", type: "RECT", width: 328, height: 1 });
    expect(result.shapes[4].attrs).toEqual({ id: "lost", type: "RECT", width: 1, height: 20 });
    expect(result.shapes[5].attrs).toEqual({ id: "t", type: "TEXT", text: "Hi" });
    expect(sanitizeShapesForSave([valid, flipped, doc]).fixes).toBe(0);
  });

  it("leaves out only shapes whose data can't be serialized", () => {
    const circular: Record<string, unknown> = { id: "bad", type: "RECT" };
    circular.self = circular;
    const good = shape({ id: "ok" });
    const result = partitionSaveableShapes([good, shape(circular)]);

    expect(result.shapes).toEqual([good]);
    expect(result.unsaved).toEqual([
      { id: "bad", type: "RECT", name: undefined, reason: "Shape data couldn't be read" },
    ]);
    const all = [good];
    expect(partitionSaveableShapes(all).shapes).toBe(all);
  });

  it("counts shapes that were saved and are gone now, nested ones included", () => {
    const before = [shape({ id: "a" }), shape({ id: "g" }, [shape({ id: "c" })])];
    expect(countShapesRemovedSince(before, [shape({ id: "a" })])).toBe(2);
    expect(countShapesRemovedSince(before, before)).toBe(0);
    expect(countShapesRemovedSince(undefined, [])).toBe(0);
  });
});
