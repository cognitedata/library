import { render } from "@testing-library/react";
import Konva from "konva";
import type { MutableRefObject } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { executeToggleLock } from "@/ornate/actions/execute";
import { LOCK_BADGE_LABEL, LOCK_BADGE_NAME, lockBadgeRect } from "@/ornate/lock/lock-badge";
import { CogniteOrnate } from "@/ornate/ornate";
import { mountOrnateContainer } from "@/test-utils/konva-mock";

import { LockBadgeOverlay } from "./LockBadgeOverlay";

describe("LockBadgeOverlay", () => {
  let ornate: CogniteOrnate;
  let viewer: MutableRefObject<CogniteOrnate | undefined>;

  beforeEach(() => {
    mountOrnateContainer("lock-overlay-host");
    ornate = new CogniteOrnate({ container: "#lock-overlay-host" });
    viewer = { current: ornate };
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const addDocument = (id: string, locked = false) => {
    const doc = new Konva.Group({ id, type: "FILE_URL", name: "FILE_URL", x: 100, y: 200, locked });
    doc.add(new Konva.Rect({ width: 800, height: 600, preventSerialize: true }));
    ornate.layers.main.add(doc);
    return doc;
  };

  const badgeCount = () =>
    ornate.layers.main.getChildren((child) => child.name() === LOCK_BADGE_NAME).length;

  it("badges the locked documents already on the canvas", () => {
    addDocument("doc", true);
    addDocument("other");
    render(<LockBadgeOverlay ornateViewer={viewer} />);
    expect(badgeCount()).toBe(1);
  });

  it("follows lock, unlock, undo and redo", () => {
    const doc = addDocument("doc");
    ornate.history.rebase();
    render(<LockBadgeOverlay ornateViewer={viewer} />);
    expect(badgeCount()).toBe(0);

    executeToggleLock(ornate, [doc]);
    expect(badgeCount()).toBe(1);
    ornate.history.undo();
    expect(badgeCount()).toBe(0);
    ornate.history.redo();
    expect(badgeCount()).toBe(1);
    executeToggleLock(ornate, [ornate.getNodeById("doc") as Konva.Node]);
    expect(badgeCount()).toBe(0);
  });

  it("catches up when a document's pixels finish mounting", () => {
    render(<LockBadgeOverlay ornateViewer={viewer} />);
    addDocument("doc", true);
    ornate.stage.fire("fileUrlRasterReady");
    expect(badgeCount()).toBe(1);
  });

  it("removes its badges and stops listening when it unmounts", () => {
    addDocument("doc", true);
    const { unmount } = render(<LockBadgeOverlay ornateViewer={viewer} />);
    unmount();
    expect(badgeCount()).toBe(0);
    addDocument("later", true);
    ornate.emitSaveEvent();
    expect(badgeCount()).toBe(0);
  });

  it("shows a Locked tooltip while the pointer is over a badge", () => {
    const doc = addDocument("doc", true);
    render(<LockBadgeOverlay ornateViewer={viewer} />);
    const container = ornate.stage.container();
    const { x, y, size } = lockBadgeRect(doc, ornate.layers.main);
    const moveTo = (point: { x: number; y: number }) => {
      vi.spyOn(ornate.stage, "getRelativePointerPosition").mockReturnValue(point);
      ornate.stage.fire("mousemove", { evt: new MouseEvent("mousemove") });
    };

    moveTo({ x: x + size / 2, y: y + size / 2 });
    expect(container.getAttribute("title")).toBe(LOCK_BADGE_LABEL);

    moveTo({ x: x + 200, y: y + 200 });
    expect(container.hasAttribute("title")).toBe(false);

    moveTo({ x: x + 1, y: y + 1 });
    expect(container.getAttribute("title")).toBe(LOCK_BADGE_LABEL);
    ornate.stage.fire("mouseleave");
    expect(container.hasAttribute("title")).toBe(false);
  });
});
