import { describe, expect, it } from "vitest";

import { drawingWrapperId, migrateLegacyDrawingWrappers } from "./drawing-wrapper";
import type { OrnateExport, OrnateShapeObject } from "./ornate";

const obj = (attrs: Record<string, unknown>, children?: OrnateShapeObject[]) =>
  ({
    attrs,
    className: "Group",
    ...(children ? { children } : {}),
  }) as unknown as OrnateShapeObject;

const deepFreeze = <T>(value: T): T => {
  if (value && typeof value === "object" && !Object.isFrozen(value)) {
    Object.freeze(value);
    for (const v of Object.values(value as object)) deepFreeze(v);
  }
  return value;
};

describe("migrateLegacyDrawingWrappers", () => {
  const legacy = (): OrnateExport => [
    obj({ id: "doc-1", type: "FILE_URL" }),
    obj({ id: "doc-1", type: "GROUP" }, [obj({ id: "r1", groupId: "doc-1" })]),
  ];

  it("gives a shared-id wrapper its own id and points it at the document", () => {
    const out = migrateLegacyDrawingWrappers(legacy());
    const wrapper = out[1].attrs as unknown as Record<string, unknown>;
    expect(wrapper.id).toBe(drawingWrapperId("doc-1"));
    expect(wrapper.wrapsFileId).toBe("doc-1");
    expect((out[0].attrs as unknown as Record<string, unknown>).id).toBe("doc-1");
  });

  it("returns the very same array when there is nothing to migrate", () => {
    const current = [
      obj({ id: "doc-1", type: "FILE_URL" }),
      obj({ id: "drawings-doc-1", type: "GROUP", wrapsFileId: "doc-1" }, [obj({ id: "r1" })]),
    ] as OrnateExport;
    expect(migrateLegacyDrawingWrappers(current)).toBe(current);
  });

  it("treats documents already on the canvas as documents (childless legacy wrapper)", () => {
    const wrapperOnly: OrnateExport = [obj({ id: "doc-1", type: "GROUP" })];
    // Without the canvas hint a childless wrapper is indistinguishable from a plain group.
    expect(migrateLegacyDrawingWrappers(wrapperOnly)).toBe(wrapperOnly);

    const out = migrateLegacyDrawingWrappers(wrapperOnly, ["doc-1"]);
    const attrs = out[0].attrs as unknown as Record<string, unknown>;
    expect(attrs.id).toBe(drawingWrapperId("doc-1"));
    expect(attrs.wrapsFileId).toBe("doc-1");
  });

  it("is copy-on-write: a deep-frozen export migrates without throwing", () => {
    const frozen = deepFreeze(legacy());
    let out: OrnateExport = [];
    expect(() => {
      out = migrateLegacyDrawingWrappers(frozen);
    }).not.toThrow();
    expect(out).not.toBe(frozen);
    expect((out[1].attrs as unknown as Record<string, unknown>).wrapsFileId).toBe("doc-1");
    // The input is untouched.
    expect((frozen[1].attrs as unknown as Record<string, unknown>).id).toBe("doc-1");
    expect((frozen[1].attrs as unknown as Record<string, unknown>).wrapsFileId).toBeUndefined();
  });

  it("is idempotent", () => {
    const once = migrateLegacyDrawingWrappers(legacy());
    expect(migrateLegacyDrawingWrappers(once)).toBe(once);
  });
});
