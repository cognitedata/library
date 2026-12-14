import type { BlueprintDefinition } from "@/Blueprint/typings";
import { type ExportGuardInput, checkExportComplete } from "@/Blueprint/utils/export-guard";
import type { OrnateShapeObject } from "@/ornate/ornate";
import { describe, expect, it } from "vitest";

const shape = (id: string): OrnateShapeObject =>
  ({ className: "Rect", attrs: { id, type: "RECT" }, children: [] }) as never;

const tsShape = (id: string, ts: string): OrnateShapeObject =>
  ({ className: "Group", attrs: { id, coreTimeseriesExternalId: ts }, children: [] }) as never;

const def = (shapes: OrnateShapeObject[]): BlueprintDefinition =>
  ({
    externalId: "export-guard-bp",
    name: "bp",
    ornateShapes: shapes,
    timeSeriesTags: [],
    ruleGroups: [],
    ruleBundles: [],
    shapeRuleGroups: {},
  }) as never;

const input = (over: Partial<ExportGuardInput> = {}): ExportGuardInput => ({
  externalId: "export-guard-bp",
  exportedShapes: [shape("a")],
  exportFailedCount: 0,
  base: def([shape("a")]),
  lastSaved: def([shape("a")]),
  canvasLoadSettled: true,
  canUndo: false,
  ruleLoadComplete: true,
  ...over,
});

describe("checkExportComplete", () => {
  it("accepts a complete export", () => {
    expect(checkExportComplete(input())).toEqual({ ok: true });
  });

  it("rejects an empty export of a blueprint that has shapes", () => {
    expect(checkExportComplete(input({ exportedShapes: [] }))).toEqual({
      ok: false,
      kind: "empty",
    });
  });

  it("accepts an empty export after the user deleted everything (undo step exists)", () => {
    expect(checkExportComplete(input({ exportedShapes: [], canUndo: true })).ok).toBe(true);
  });

  it("rejects an empty export while the canvas is still loading, even with undo history", () => {
    expect(
      checkExportComplete(input({ exportedShapes: [], canUndo: true, canvasLoadSettled: false }))
    ).toEqual({
      ok: false,
      kind: "empty",
    });
  });

  it("rejects a much smaller export than the saved state", () => {
    const many = Array.from({ length: 100 }, (_, i) => shape(`s${i}`));
    const result = checkExportComplete(
      input({ base: def(many), lastSaved: def(many), exportedShapes: many.slice(0, 10) })
    );
    expect(result).toMatchObject({ ok: false, kind: "incomplete-count" });
  });

  it("allows a smaller export when the shapes were removed on purpose", () => {
    const many = Array.from({ length: 100 }, (_, i) => shape(`s${i}`));
    const result = checkExportComplete(
      input({
        base: def(many),
        lastSaved: def(many),
        exportedShapes: many.slice(0, 10),
        canUndo: true,
      })
    );
    expect(result.ok).toBe(true);
  });

  it("rejects an export that dropped time series shapes", () => {
    const withTs = def([shape("a"), tsShape("t1", "ts-1")]);
    const result = checkExportComplete(
      input({ base: withTs, lastSaved: withTs, exportedShapes: [shape("a")] })
    );
    expect(result).toMatchObject({
      ok: false,
      kind: "ts-dropped",
      priorTsCount: 1,
      exportTsCount: 0,
    });
  });
});
