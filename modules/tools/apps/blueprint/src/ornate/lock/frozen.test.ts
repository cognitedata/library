import Konva from "konva";
import { describe, expect, it, vi } from "vitest";

import { createKonvaStage } from "@/test-utils/konva-mock";

import type { CogniteOrnate } from "../ornate";
import {
  LOCKED_ATTEMPT_EVENT,
  buildNodeIndex,
  isFrozenDrawTarget,
  reportLockedAttempt,
} from "./frozen";

/** A document with its sheet pixels, one annotation box and a drawing in its drawings group. */
function canvasWithDocument(locked: boolean) {
  const { stage } = createKonvaStage();
  const main = new Konva.Layer();
  stage.add(main);
  const doc = new Konva.Group({ id: "doc", type: "FILE_URL", locked });
  const sheet = new Konva.Rect({ width: 500, height: 400, groupId: "doc", forceSelectGroup: true });
  doc.add(sheet);
  const box = new Konva.Rect({ id: "box", type: "RECT", parentFileId: "doc" });
  const wrapper = new Konva.Group({ id: "drawings-doc", type: "GROUP", wrapsFileId: "doc" });
  const drawing = new Konva.Rect({ id: "drawing", type: "RECT", groupId: "doc" });
  wrapper.add(drawing);
  const free = new Konva.Rect({ id: "free", type: "RECT" });
  main.add(doc, box, wrapper, free);
  const ornate = { stage, layers: { main } } as Pick<CogniteOrnate, "stage" | "layers">;
  return { ornate, stage, sheet, box, drawing, free, index: () => buildNodeIndex(ornate) };
}

describe("isFrozenDrawTarget", () => {
  it("is true for every part of a locked document", () => {
    const { sheet, box, drawing, index } = canvasWithDocument(true);
    expect(isFrozenDrawTarget(sheet, index())).toBe(true);
    expect(isFrozenDrawTarget(box, index())).toBe(true);
    expect(isFrozenDrawTarget(drawing, index())).toBe(true);
  });

  it("is false for an unlocked document, a free shape and the empty canvas", () => {
    const locked = canvasWithDocument(true);
    expect(isFrozenDrawTarget(locked.free, locked.index())).toBe(false);
    expect(isFrozenDrawTarget(locked.stage, locked.index())).toBe(false);
    const unlocked = canvasWithDocument(false);
    expect(isFrozenDrawTarget(unlocked.sheet, unlocked.index())).toBe(false);
    expect(isFrozenDrawTarget(unlocked.drawing, unlocked.index())).toBe(false);
  });

  it("is true when the group a new shape would join is locked, by document or wrapper id", () => {
    const { free, index } = canvasWithDocument(true);
    free.setAttr("groupId", "doc");
    expect(isFrozenDrawTarget(free, index())).toBe(true);
    free.setAttr("groupId", "drawings-doc");
    expect(isFrozenDrawTarget(free, index())).toBe(true);
    free.setAttr("groupId", undefined);
    free.setAttr("attachedToGroup", "doc");
    expect(isFrozenDrawTarget(free, index())).toBe(true);
    free.setAttr("attachedToGroup", "missing");
    expect(isFrozenDrawTarget(free, index())).toBe(false);
    // Like the tools: an empty attachedToGroup falls back to groupId.
    free.setAttr("attachedToGroup", "");
    free.setAttr("groupId", "doc");
    expect(isFrozenDrawTarget(free, index())).toBe(true);
  });
});

describe("reportLockedAttempt", () => {
  it("fires the locked attempt event on the stage every time", () => {
    const { ornate, stage } = canvasWithDocument(true);
    const onAttempt = vi.fn();
    stage.on(LOCKED_ATTEMPT_EVENT, onAttempt);
    reportLockedAttempt(ornate);
    reportLockedAttempt(ornate);
    expect(onAttempt).toHaveBeenCalledTimes(2);
  });
});
