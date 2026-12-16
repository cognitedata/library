import { restyleLegacyDiagramAnnotationMarkersOnStage } from "@/Blueprint/utils/annotation-canvas";
import { CogniteOrnate, type OrnateExport } from "@/ornate/ornate";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

/**
 * Blueprints saved by older versions can hold a text with a rule-paint base (`_originalAttrs`) that
 * names the default opacity. Exporting such a text drops the base and restores its paint; writing
 * an explicit `opacity: 1` for it made the next load export something else again (the load takes
 * the default off), so every open-and-save of the blueprint flipped the text between two states.
 */

const text = (attrs: Record<string, unknown>) => ({
  className: "Text",
  attrs: {
    id: "t1",
    type: "TEXT",
    name: "drawing",
    userGenerated: true,
    x: 10,
    y: 20,
    text: "label",
    fill: "rgb(26, 26, 26)",
    fontSize: 8,
    ...attrs,
  },
});

describe("a text with a stored rule-paint base", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("text-paint-base-host");
    ornate = new CogniteOrnate({ container: "#text-paint-base-host" });
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const loadAndExport = (shapes: unknown[]): OrnateExport => {
    ornate.load(structuredClone(shapes) as never);
    restyleLegacyDiagramAnnotationMarkersOnStage(ornate.stage);
    return ornate.export();
  };

  it("exports without the base and without an explicit default opacity", () => {
    const [exported] = loadAndExport([
      text({ _originalAttrs: { fill: "rgb(26, 26, 26)", opacity: 1 } }),
    ]);
    expect(exported.attrs).not.toHaveProperty("_originalAttrs");
    expect(exported.attrs).not.toHaveProperty("opacity");
    expect(exported.attrs.fill).toBe("rgb(26, 26, 26)");
    expect(exported.attrs.text).toBe("label");
  });

  it("exports the same thing again when the export is loaded", () => {
    const first = loadAndExport([
      text({ _originalAttrs: { fill: "rgb(26, 26, 26)", opacity: 1 } }),
    ]);
    expect(loadAndExport(first)).toEqual(first);
  });

  it("still restores the paint a rule changed", () => {
    const [exported] = loadAndExport([
      text({ opacity: 0.4, fill: "red", _originalAttrs: { fill: "rgb(26, 26, 26)", opacity: 1 } }),
    ]);
    expect(exported.attrs.fill).toBe("rgb(26, 26, 26)");
    expect(exported.attrs.opacity).toBe(1);
  });
});
