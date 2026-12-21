import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { CogniteOrnate } from "../ornate";
import { LOCK_BADGE_NAME, removeLockBadges, syncLockBadges } from "./lock-badge";

describe("lock badge", () => {
  let ornate: CogniteOrnate;
  let layer: Konva.Layer;

  beforeEach(() => {
    mountOrnateContainer("lock-badge-host");
    ornate = new CogniteOrnate({ container: "#lock-badge-host" });
    layer = ornate.layers.main;
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("shows one non-serializable badge on locked documents and removes it when unlocked", () => {
    const locked = new Konva.Group({
      id: "doc-locked",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 100,
      y: 200,
      locked: true,
    });
    locked.add(new Konva.Rect({ width: 800, height: 600, preventSerialize: true }));
    const open = new Konva.Group({
      id: "doc-open",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 0,
      y: 0,
    });
    layer.add(locked, open);

    syncLockBadges(layer);
    syncLockBadges(layer);
    const badges = () => layer.getChildren((child) => child.name() === LOCK_BADGE_NAME);
    expect(badges()).toHaveLength(1);
    expect(badges()[0].attrs.decorationOf).toBe("doc-locked");
    expect(badges()[0].attrs.preventSerialize).toBe(true);

    removeLockBadges(layer);
    expect(badges()).toHaveLength(0);
  });
});
