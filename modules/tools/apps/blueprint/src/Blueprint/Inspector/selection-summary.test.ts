import { createKonvaStage } from "@/test-utils/konva-mock";
import Konva from "konva";
import { describe, expect, it } from "vitest";
import { describeAttached, describeSelection, summarizeSelection } from "./selection-summary";

function canvas() {
  const { stage } = createKonvaStage();
  const main = new Konva.Layer();
  stage.add(main);
  const doc = new Konva.Group({ id: "doc", type: "FILE_URL" });
  doc.add(new Konva.Rect({ width: 500, height: 400, groupId: "doc" }));
  const box = new Konva.Rect({ id: "box", type: "RECT", parentFileId: "doc" });
  const wrapper = new Konva.Group({ id: "drawings-doc", type: "GROUP", wrapsFileId: "doc" });
  const drawing = new Konva.Rect({ id: "drawing", type: "RECT", groupId: "doc" });
  wrapper.add(drawing);
  const free = new Konva.Rect({ id: "free", type: "RECT" });
  const text = new Konva.Text({ id: "text", type: "TEXT" });
  const series = new Konva.Rect({ id: "ts", type: "RECT", coreTimeseriesExternalId: "ts-1" });
  main.add(doc, box, wrapper, free, text, series);
  return { ornate: { layers: { main } }, doc, box, drawing, free, text, series };
}

describe("summarizeSelection", () => {
  it("counts what a multi-selection holds", () => {
    const { ornate, free, text, series } = canvas();
    const summary = summarizeSelection(ornate, [free, text, series]);
    expect(summary).toMatchObject({
      total: 3,
      sheets: 0,
      drawings: 1,
      text: 1,
      timeSeries: 1,
      attached: 0,
    });
    expect(describeSelection(summary)).toBe("1 drawing, 1 text, 1 time series");
  });

  it("counts the unselected items that ride along with a selected sheet", () => {
    const { ornate, doc, free } = canvas();
    expect(summarizeSelection(ornate, [doc]).attached).toBe(2);
    expect(summarizeSelection(ornate, [doc, free])).toMatchObject({ sheets: 1, attached: 2 });
  });

  it("does not count attached items that are selected too", () => {
    const { ornate, doc, box } = canvas();
    expect(summarizeSelection(ornate, [doc, box]).attached).toBe(1);
  });

  it("has nothing attached without a sheet", () => {
    const { ornate, drawing } = canvas();
    expect(summarizeSelection(ornate, [drawing]).attached).toBe(0);
  });

  it("words the attached line", () => {
    expect(describeAttached(1)).toBe(
      "Includes 1 attached item. They move and delete with the sheet."
    );
    expect(describeAttached(3)).toContain("3 attached items");
  });
});
