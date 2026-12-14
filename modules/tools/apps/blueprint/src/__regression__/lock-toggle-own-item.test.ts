import { executeToggleLock } from "@/ornate/actions/execute";
import { buildNodeIndex, isNodeFrozen } from "@/ornate/lock/frozen";
import { selectionLock } from "@/ornate/lock/selection";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes/rect/rect";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

const FILE = "file-1";

describe("lock and unlock act on exactly the selected item", () => {
  let ornate: CogniteOrnate;
  let sheet: Konva.Group;
  let rect: Konva.Node;
  let text: Konva.Text;
  let linked: Konva.Rect;

  beforeEach(() => {
    mountOrnateContainer("lock-own");
    ornate = new CogniteOrnate({ container: "#lock-own" });
    sheet = new Konva.Group({ id: FILE, type: "FILE_URL", name: "FILE_URL", fileName: "a.pdf" });
    sheet.add(
      new Konva.Rect({
        width: 400,
        height: 300,
        groupId: FILE,
        forceSelectGroup: true,
        preventSerialize: true,
      })
    );
    ornate.layers.main.add(sheet);
    ornate.addShape([
      new Rect({ id: "rect", type: "RECT", groupId: FILE, parentFileId: FILE, x: 10, y: 10 }),
      new Rect({ id: "other", type: "RECT", groupId: FILE, parentFileId: FILE, x: 50, y: 10 }),
    ]);
    rect = ornate.getNodeById("rect") as Konva.Node;
    text = new Konva.Text({
      id: "text",
      type: "TEXT",
      text: "hello",
      groupId: FILE,
      parentFileId: FILE,
    });
    ornate.getOrCreateDrawingWrapper(FILE).add(text);
    linked = new Konva.Rect({
      id: "linked",
      type: "RECT",
      name: "drawing",
      coreAssetExternalId: "A-1",
      coreAssetSpace: "sp",
      groupId: FILE,
      parentFileId: FILE,
    });
    ornate.getOrCreateDrawingWrapper(FILE).add(linked);
    ornate.history.rebase();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const frozen = (n: Konva.Node) => isNodeFrozen(n, buildNodeIndex(ornate));

  it("builds the sheet, its drawings wrapper and the shapes the way the app does", () => {
    const wrapper = ornate.groups[FILE];
    expect(wrapper.attrs.wrapsFileId).toBe(FILE);
    expect(rect.getParent()).toBe(wrapper);
  });

  for (const name of ["rect", "text", "linked"] as const) {
    it(`lock then unlock a ${name} on a sheet never touches the sheet`, () => {
      const node = ornate.getNodeById(name) as Konva.Node;
      expect(selectionLock(ornate, [node])).toMatchObject({ unlock: false, eligible: [node] });
      expect(executeToggleLock(ornate, [node])).toBe(true);
      expect(node.attrs.locked).toBe(true);
      expect(sheet.attrs.locked).toBeUndefined();
      expect(ornate.groups[FILE].attrs.locked).toBeUndefined();

      expect(selectionLock(ornate, [node])).toMatchObject({ unlock: true, eligible: [node] });
      expect(executeToggleLock(ornate, [node])).toBe(false);
      expect(node.attrs.locked).toBeFalsy();
      expect(sheet.attrs.locked).toBeFalsy();
      expect(frozen(node)).toBe(false);
    });
  }

  it("locking a sheet leaves the shapes on it alone; unlocking it frees them", () => {
    expect(executeToggleLock(ornate, [sheet])).toBe(true);
    expect(sheet.attrs.locked).toBe(true);
    expect(rect.attrs.locked).toBeUndefined();
    expect(frozen(rect)).toBe(true);
    expect(selectionLock(ornate, [rect])).toMatchObject({
      eligible: [],
      reason: "Sheet is locked",
    });
    expect(executeToggleLock(ornate, [rect])).toBe(false);
    expect(sheet.attrs.locked).toBe(true);
    expect(executeToggleLock(ornate, [sheet])).toBe(false);
    expect(sheet.attrs.locked).toBeFalsy();
  });

  it("a locked shape on a locked sheet unlocks only the sheet when the sheet is chosen", () => {
    executeToggleLock(ornate, [rect]);
    executeToggleLock(ornate, [sheet]);
    executeToggleLock(ornate, [sheet]);
    expect(rect.attrs.locked).toBe(true);
    expect(sheet.attrs.locked).toBeFalsy();
  });

  it("a mixed selection of a locked and an unlocked shape locks both, then unlocks both", () => {
    const other = ornate.getNodeById("other") as Konva.Node;
    executeToggleLock(ornate, [rect]);
    expect(selectionLock(ornate, [rect, other]).unlock).toBe(false);
    executeToggleLock(ornate, [rect, other]);
    expect(rect.attrs.locked).toBe(true);
    expect(other.attrs.locked).toBe(true);
    executeToggleLock(ornate, [rect, other]);
    expect(rect.attrs.locked).toBeFalsy();
    expect(other.attrs.locked).toBeFalsy();
    expect(sheet.attrs.locked).toBeFalsy();
  });

  it("a shape together with its sheet: only the sheet is toggled", () => {
    expect(executeToggleLock(ornate, [rect, sheet])).toBe(true);
    expect(sheet.attrs.locked).toBe(true);
    expect(rect.attrs.locked).toBeUndefined();
  });

  it("a drawings wrapper is never locked; a stale lock on it can still be cleared", () => {
    const wrapper = ornate.groups[FILE];
    expect(selectionLock(ornate, [wrapper])).toMatchObject({ eligible: [], unlock: false });
    expect(executeToggleLock(ornate, [wrapper])).toBe(false);
    expect(wrapper.attrs.locked).toBeUndefined();
    expect(executeToggleLock(ornate, [wrapper, rect])).toBe(true);
    expect(wrapper.attrs.locked).toBeUndefined();
    expect(rect.attrs.locked).toBe(true);

    wrapper.setAttr("locked", true);
    expect(selectionLock(ornate, [wrapper])).toMatchObject({ eligible: [wrapper], unlock: true });
    executeToggleLock(ornate, [wrapper]);
    expect(wrapper.attrs.locked).toBe(false);
  });
});
