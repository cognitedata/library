import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// PDF rasterizer requires canvas/worker; stubbed to test shape roundtripping without PDF rendering.
vi.mock("@/ornate/shapes/file-url/pdf-to-image", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/ornate/shapes/file-url/pdf-to-image")>();
  return {
    ...actual,
    pdfToImage: vi.fn(),
    pdfRegionToImage: vi.fn(),
    releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined),
  };
});

import { buildCanvasShapeDmsExternalId } from "@/Blueprint/service/blueprint-dms-external-ids";
import { CogniteOrnate, type OrnateExport } from "@/ornate/ornate";
import { pdfToImage } from "@/ornate/shapes/file-url/pdf-to-image";

/**
 * Guards for blueprints saved before today's changes: loading and exporting them must be stable
 * (a second pass is identical, so no autosave churn) and every shape must map to a unique DMS
 * externalId (`<blueprint>_shape_<attrs.id>`), or one shape would overwrite another on save.
 */

const shape = (className: string, attrs: Record<string, unknown>, children?: unknown[]) => ({
  className,
  attrs,
  ...(children ? { children } : {}),
});

/** Pre-change shapes: the drawing wrapper shares its document's id. */
const LEGACY_EXPORT = [
  shape("Group", {
    id: "doc-1",
    type: "FILE_URL",
    name: "FILE_URL",
    x: 0,
    y: 0,
    width: 200,
    height: 150,
    mimeType: "pdf",
  }),
  shape("Group", { id: "doc-1", type: "GROUP", x: 0, y: 0 }, [
    shape("Rect", { id: "rect-1", type: "RECT", groupId: "doc-1", width: 10, height: 10 }),
  ]),
  // Diagram annotation of the document.
  shape("Rect", {
    id: "ann-1",
    type: "RECT",
    name: "drawing",
    parentFileId: "doc-1",
    x: 10,
    y: 10,
    width: 8,
    height: 8,
  }),
  // Time-series shape linked to the document.
  shape("Rect", {
    id: "ts-1",
    type: "RECT",
    name: "ts-shape",
    parentFileId: "doc-1",
    x: 40,
    y: 40,
    width: 30,
    height: 10,
  }),
  // An exploded page set: one document per page, annotations hosted by the page.
  shape("Group", {
    id: "page-1",
    type: "FILE_URL",
    name: "FILE_URL",
    x: 300,
    y: 0,
    width: 200,
    height: 150,
    mimeType: "pdf",
  }),
  shape("Group", {
    id: "page-2",
    type: "FILE_URL",
    name: "FILE_URL",
    x: 600,
    y: 0,
    width: 200,
    height: 150,
    mimeType: "pdf",
  }),
  shape("Rect", {
    id: "ann-p1",
    type: "RECT",
    name: "drawing",
    parentFileId: "page-1",
    x: 310,
    y: 10,
    width: 8,
    height: 8,
  }),
];

const allIds = (items: OrnateExport): string[] => {
  const out: string[] = [];
  const walk = (o: { attrs?: unknown; children?: unknown[] }) => {
    const id = (o.attrs as { id?: unknown } | undefined)?.id;
    if (typeof id === "string") out.push(id);
    for (const c of (o.children ?? []) as (typeof o)[]) walk(c);
  };
  for (const o of items) walk(o as never);
  return out;
};

describe("legacy blueprint round trip", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    vi.mocked(pdfToImage).mockResolvedValue({
      image: Object.assign(new Image(), { width: 100, height: 100 }),
      pdf: { numPages: 1 } as never,
      injectedStyleEls: [],
      rasterWidth: 100,
      rasterHeight: 100,
      unscaledPageWidth: 100,
      unscaledPageHeight: 100,
    });
    mountOrnateContainer("legacy-roundtrip-host");
    ornate = new CogniteOrnate({ container: "#legacy-roundtrip-host" });
    ornate.registerFileUrlExplodeMerge({
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
    });
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    vi.clearAllMocks();
  });

  const specifics = () => ({ fileUrl: ornate.getFileUrlExplodeMerge() });
  const load = (data: unknown) => ornate.load(data as never, specifics());
  const loadLegacy = () => load(structuredClone(LEGACY_EXPORT));

  it("exports every legacy shape, with the wrapper moved off the document's id", () => {
    loadLegacy();
    const exported = ornate.export();
    const ids = allIds(exported);
    for (const id of ["doc-1", "rect-1", "ann-1", "ts-1", "page-1", "page-2", "ann-p1"]) {
      expect(ids, id).toContain(id);
    }
    const wrapper = exported.find((o) => (o.attrs as { type?: string }).type === "GROUP");
    expect((wrapper?.attrs as { id?: string }).id).toBe("drawings-doc-1");
    expect((wrapper?.attrs as { wrapsFileId?: string }).wrapsFileId).toBe("doc-1");
  });

  it("a second load/export pass is identical (no autosave churn)", () => {
    loadLegacy();
    const first = structuredClone(ornate.export());
    load(structuredClone(first));
    const second = ornate.export();
    expect(second).toEqual(first);
    load(structuredClone(second));
    expect(ornate.export()).toEqual(first);
  });

  it("does not mutate the data it is given (it may be frozen Recoil state)", () => {
    const frozen = structuredClone(LEGACY_EXPORT);
    const deepFreeze = (v: unknown): void => {
      if (v && typeof v === "object" && !Object.isFrozen(v)) {
        Object.freeze(v);
        for (const c of Object.values(v)) deepFreeze(c);
      }
    };
    deepFreeze(frozen);
    expect(() => load(frozen)).not.toThrow();
    expect(ornate.export().length).toBeGreaterThan(0);
  });

  it("gives every shape a unique id, hence a unique DMS externalId", async () => {
    loadLegacy();
    const ids = allIds(ornate.export());
    expect(new Set(ids).size).toBe(ids.length);
    const dmsIds = await Promise.all(ids.map((id) => buildCanvasShapeDmsExternalId("bp-1", id)));
    expect(new Set(dmsIds).size).toBe(dmsIds.length);
  });

  it("migrates a childless legacy wrapper imported after its document", () => {
    load(structuredClone([LEGACY_EXPORT[0]]));
    ornate.import(
      structuredClone([shape("Group", { id: "doc-1", type: "GROUP" }, [])]) as never,
      specifics()
    );
    const ids = allIds(ornate.export());
    expect(ids.filter((id) => id === "doc-1")).toHaveLength(1);
    expect(ids).toContain("drawings-doc-1");
  });
});
