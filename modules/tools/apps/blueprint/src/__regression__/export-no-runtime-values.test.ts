import {
  configureDefaultDiagramAnnotationMarker,
  syncLinkedShapeLooks,
} from "@/Blueprint/utils/annotation-canvas";
import { sanitizeShapesForSave } from "@/Blueprint/utils/save-robustness";
import { executeToggleLock } from "@/ornate/actions/execute";
import { changeAttachment } from "@/ornate/attachment";
import { syncLockBadges } from "@/ornate/lock/lock-badge";
import { CogniteOrnate } from "@/ornate/ornate";
import { Line } from "@/ornate/shapes/line/line";
import { Rect } from "@/ornate/shapes/rect/rect";
import { Text } from "@/ornate/shapes/text/text";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

/** Every function or non-finite number found in an export, with where it sits. */
function runtimeValues(value: unknown, path = "export", found: string[] = []): string[] {
  if (typeof value === "function") found.push(path);
  else if (typeof value === "number" && !Number.isFinite(value)) found.push(path);
  else if (Array.isArray(value)) value.forEach((v, i) => runtimeValues(v, `${path}[${i}]`, found));
  else if (value && typeof value === "object") {
    for (const [key, v] of Object.entries(value)) runtimeValues(v, `${path}.${key}`, found);
  }
  return found;
}

describe("an ordinary blueprint exports no runtime values", () => {
  let ornate: CogniteOrnate;
  beforeEach(() => {
    mountOrnateContainer("export-clean");
    ornate = new CogniteOrnate({ container: "#export-clean" });
    ornate.layers.main.add(new Konva.Group({ id: "sheet", type: "FILE_URL" }));
    ornate.addShape([
      new Rect({
        id: "rect",
        x: 1,
        y: 1,
        width: 40,
        height: 20,
        userGenerated: true,
        name: "drawing",
      }),
      new Rect({
        id: "thin",
        x: 1,
        y: 1,
        width: 300,
        height: 8,
        userGenerated: true,
        name: "drawing",
      }),
      new Line({ id: "line", points: [0, 0, 50, 50], stroke: "red", name: "drawing" }),
      new Text({ id: "text", x: 1, y: 1, text: "hi", width: 100, fontSize: 18, fill: "black" }),
      new Text({
        id: "framed",
        x: 1,
        y: 1,
        text: "hi",
        width: 100,
        fontSize: 18,
        fill: "black",
        textBorder: "#000",
        textBorderWidth: 3,
        textBackground: "#fff",
      }),
      new Rect({
        id: "on-sheet",
        groupId: "sheet",
        x: 1,
        y: 1,
        width: 40,
        height: 20,
        userGenerated: true,
        name: "drawing",
      }),
      new Rect({
        id: "linked",
        x: 1,
        y: 1,
        width: 40,
        height: 20,
        userGenerated: true,
        name: "drawing",
        coreAssetExternalId: "pump",
        coreAssetSpace: "space",
      }),
    ]);
    const box = new Konva.Rect({
      id: "ann-1-shape-sheet",
      type: "RECT",
      name: "drawing",
      parentFileId: "sheet",
      coreAssetExternalId: "pump",
      width: 10,
      height: 10,
    });
    ornate.layers.main.add(box);
    configureDefaultDiagramAnnotationMarker(box, ornate.stage);
    syncLinkedShapeLooks([ornate.getNodeById("linked") as Konva.Node]);
    ornate.history.rebase();
  });
  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const node = (id: string) => ornate.getNodeById(id) as Konva.Node;

  it("cleans nothing from fresh shapes, text, a locked sheet item and an attached item", () => {
    ornate.transformer.setSelectedNodes([node("thin"), node("framed")] as never);
    executeToggleLock(ornate, [node("on-sheet")]);
    changeAttachment(ornate, node("rect"), "sheet");
    syncLockBadges(ornate.layers.main);

    const exported = ornate.export();
    expect(runtimeValues(exported)).toEqual([]);
    expect(sanitizeShapesForSave(exported as never).fixes).toBe(0);
    expect(node("on-sheet").attrs.locked).toBe(true);
    expect(JSON.stringify(exported)).not.toContain("lock-badge");
  });
});
