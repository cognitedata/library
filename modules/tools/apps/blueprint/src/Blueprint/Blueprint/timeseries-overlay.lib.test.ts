import Konva from "konva";
import { describe, expect, it } from "vitest";
import {
  buildLabelCandidates,
  collectBindings,
  compactNumericLabel,
  countUniqueTimeseriesOnStage,
  fitLabelToWidth,
  latestPipelineStateFromQuery,
  measureTextWidth,
  uniqueCandidates,
} from "./timeseries-overlay.lib";

describe("latestPipelineStateFromQuery", () => {
  it("maps react-query flags to pipeline states", () => {
    expect(
      latestPipelineStateFromQuery({ isPending: true, isSuccess: false, isError: false })
    ).toBe("loading");
    expect(
      latestPipelineStateFromQuery({ isPending: false, isSuccess: false, isError: true })
    ).toBe("error");
    expect(
      latestPipelineStateFromQuery({ isPending: false, isSuccess: true, isError: false })
    ).toBe("success");
    expect(
      latestPipelineStateFromQuery({ isPending: false, isSuccess: false, isError: false })
    ).toBe("idle");
  });
});

describe("compactNumericLabel", () => {
  it("formats magnitudes and units", () => {
    expect(compactNumericLabel(1_500_000, "psi", 1)).toBe("1.5M psi");
    expect(compactNumericLabel(2500, "bar")).toBe("2.5k bar");
    expect(compactNumericLabel(150)).toBe("150");
    expect(compactNumericLabel(15.5, "", 1)).toBe("15.5");
    expect(compactNumericLabel(3.14)).toBe("3.1");
  });
});

describe("uniqueCandidates", () => {
  it("dedupes empty and repeated entries", () => {
    expect(uniqueCandidates(["a", "", "a", "b"])).toEqual(["a", "b"]);
  });
});

describe("collectBindings", () => {
  it("collects drawing nodes with timeseries external ids", () => {
    const stage = new Konva.Stage({ container: document.createElement("div") });
    const layer = new Konva.Layer();
    const shape = new Konva.Rect({
      id: "ts-shape-1",
      name: "drawing",
      coreTimeseriesExternalId: "ts-1",
      coreTimeseriesSpace: "space-1",
      coreTimeseriesUnit: "psi",
    });
    layer.add(shape);
    stage.add(layer);

    expect(collectBindings(stage)).toEqual([
      {
        shapeId: "ts-shape-1",
        externalId: "ts-1",
        space: "space-1",
        unit: "psi",
      },
    ]);
    expect(collectBindings(undefined)).toEqual([]);
  });
});

describe("countUniqueTimeseriesOnStage", () => {
  it("counts unique non-empty external ids", () => {
    const stage = new Konva.Stage({ container: document.createElement("div") });
    const layer = new Konva.Layer();
    layer.add(new Konva.Rect({ name: "drawing", coreTimeseriesExternalId: "ts-1" }));
    layer.add(new Konva.Rect({ name: "drawing", coreTimeseriesExternalId: "ts-1" }));
    layer.add(new Konva.Rect({ name: "drawing", coreTimeseriesExternalId: "ts-2" }));
    stage.add(layer);
    expect(countUniqueTimeseriesOnStage(stage)).toBe(2);
  });

  it("does not count shapes the user linked to a time series (they carry no value text)", () => {
    const stage = new Konva.Stage({ container: document.createElement("div") });
    const layer = new Konva.Layer();
    layer.add(new Konva.Rect({ name: "drawing", coreTimeseriesExternalId: "ts-1" }));
    layer.add(
      new Konva.Rect({
        name: "drawing",
        coreTimeseriesExternalId: "ts-linked",
        manualLink: "timeseries",
      })
    );
    stage.add(layer);
    expect(countUniqueTimeseriesOnStage(stage)).toBe(1);
  });
});

describe("buildLabelCandidates", () => {
  it("returns em dash when latest is missing", () => {
    expect(buildLabelCandidates(undefined)).toEqual(["—"]);
  });

  it("progressively shortens numeric labels", () => {
    const candidates = buildLabelCandidates({ value: 1_234_567.89 }, "psi");
    expect(candidates[0]).toBe("1234567.89 psi");
    expect(candidates).toContain("1.2M psi");
  });
});

describe("buildLabelCandidates keeps the unit", () => {
  const numeric = { value: 42.7123 };

  it("tries every form with the unit before any form without it", () => {
    expect(buildLabelCandidates(numeric, "psi")).toEqual([
      "42.71 psi",
      "42.7 psi",
      "43 psi",
      "42.7",
      "43",
    ]);
  });

  it("keeps the unit through the compact forms of large values", () => {
    const candidates = buildLabelCandidates({ ...numeric, value: 12_345.678 }, "psi");
    const firstWithoutUnit = candidates.findIndex((c) => !c.endsWith(" psi"));
    expect(candidates.slice(0, firstWithoutUnit)).toEqual([
      "12345.68 psi",
      "12345.7 psi",
      "12346 psi",
      "12.3k psi",
      "12k psi",
    ]);
    expect(candidates.slice(firstWithoutUnit).every((c) => !c.includes("psi"))).toBe(true);
  });

  it("ignores a blank unit and keeps string series as value with unit, then truncations", () => {
    expect(buildLabelCandidates(numeric, "  ")).not.toContain(" ");
    expect(buildLabelCandidates({ value: "RUNNING" }, "st")).toEqual([
      "RUNNING st",
      "RUNNING",
      "RUNNIN st",
      "RUNNIN",
      "RUNN st",
      "RUNN",
      "RUN st",
      "RUN",
      "RU st",
      "RU",
      "R st",
      "R",
    ]);
  });

  it("drops the unit only when no unit form fits at the smallest font", () => {
    // Text width grows with characters and font size, like the real canvas text.
    let content = "";
    let size = 0;
    const textNode = {
      setAttrs: (attrs: { text: string; fontSize: number }) => {
        content = attrs.text;
        size = attrs.fontSize;
      },
      width: () => content.length * size * 0.6,
    } as unknown as Konva.Text;
    const candidates = buildLabelCandidates(numeric, "psi");

    // "43 psi" fits at the minimum font (18); the unitless forms would fit at larger fonts.
    const fitted = fitLabelToWidth(textNode, candidates, 19, 11, 5);
    expect(fitted).toEqual({ text: "43 psi", fontSize: 5 });

    const tooNarrow = fitLabelToWidth(textNode, candidates, 7, 11, 5);
    expect(tooNarrow.text).toBe("43");
  });
});

describe("fitLabelToWidth", () => {
  it("shrinks font until text fits max width", () => {
    const textNode = new Konva.Text();
    const candidates = ["LONG LABEL", "SHORT"];
    const result = fitLabelToWidth(textNode, candidates, 40, 11, 5);
    expect(result.text).toBeTruthy();
    expect(result.fontSize).toBeGreaterThanOrEqual(5);
    expect(measureTextWidth(textNode, result.text, result.fontSize)).toBeLessThanOrEqual(40);
  });
});
