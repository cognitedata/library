import { act, renderHook, screen } from "@testing-library/react";
import Konva from "konva";
import { type Mock, afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { LOCKED_HINT_MESSAGE, useLockedDragHint } from "@/Blueprint/hooks/useLockedDragHint";
import { ToastProvider } from "@/components/Toast/ToastProvider";
import { getActionAvailability } from "@/ornate/actions/availability";
import { executeCopy, executePaste, executeToggleLock } from "@/ornate/actions/execute";
import { LOCKED_ATTEMPT_EVENT, buildNodeIndex, isNodeFrozen } from "@/ornate/lock/frozen";
import { LOCK_BADGE_NAME, syncLockBadges } from "@/ornate/lock/lock-badge";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";
import { mountOrnateContainer } from "@/test-utils/konva-mock";

/**
 * Regression: "the blueprint freezes". The blueprint's only sheet had `locked: true`, which froze
 * the sheet, its 191 annotation boxes and every drawing in its drawings group: nothing could be
 * moved, while selection and menus still worked. The drawing tools still drew on the locked
 * sheet, so a new rectangle was frozen from the moment it was drawn; the only explanation was a
 * toast shown once per browser session, and nothing on the blueprint showed the lock.
 */

const SHEET = "sheet-h2-sys-sfd-cmd";
const BOX_COUNT = 191;

describe("locked document freeze", () => {
  let ornate: CogniteOrnate;
  let attempts: Mock<() => void>;
  const pointer = { x: 120, y: 120 };

  beforeEach(() => {
    mountOrnateContainer("locked-freeze-host");
    ornate = new CogniteOrnate({ container: "#locked-freeze-host" });
    pointer.x = 120;
    pointer.y = 120;
    vi.spyOn(ornate.stage, "getRelativePointerPosition").mockImplementation(() => ({ ...pointer }));
    vi.spyOn(ornate.stage, "getPointerPosition").mockImplementation(() => ({ ...pointer }));
    attempts = vi.fn<() => void>();
    ornate.stage.on(LOCKED_ATTEMPT_EVENT, attempts);
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  /** The affected blueprint: a locked sheet, its annotation boxes and the user's thin rectangle. */
  const loadLockedBlueprint = () => {
    const sheet = new Konva.Group({
      id: SHEET,
      type: "FILE_URL",
      name: "FILE_URL",
      fileName: "H2-SYS_SFD_CMD.pdf",
      locked: true,
    });
    const pixels = new Konva.Rect({
      width: 4000,
      height: 2800,
      groupId: SHEET,
      forceSelectGroup: true,
      preventSerialize: true,
    });
    sheet.add(pixels);
    ornate.layers.main.add(sheet);
    for (let i = 0; i < BOX_COUNT; i++) {
      ornate.layers.main.add(
        new Konva.Rect({
          id: `ann-${i}-shape-${SHEET}`,
          type: "RECT",
          name: "drawing",
          parentFileId: SHEET,
          x: 100 + (i % 20) * 150,
          y: 100 + Math.floor(i / 20) * 200,
          width: 80,
          height: 30,
        })
      );
    }
    ornate.addShape([
      new Rect({
        id: "thin",
        type: "RECT",
        x: 600,
        y: 2400,
        width: 328,
        height: 8,
        groupId: SHEET,
      }),
    ]);
    ornate.history.rebase();
    return {
      sheet,
      pixels,
      box: ornate.getNodeById(`ann-0-shape-${SHEET}`) as Konva.Node,
      thin: ornate.getNodeById("thin") as Konva.Node,
    };
  };

  const press = (target: unknown) =>
    ({ target, evt: { button: 0, buttons: 1, preventDefault: vi.fn() } }) as never;

  /** Press on `target`, drag by 100 units and release. */
  const dragOn = (target: Konva.Node) => {
    pointer.x = 120;
    pointer.y = 120;
    ornate.interactionHandler.onStageMouseDown(press(target));
    pointer.x = 220;
    pointer.y = 220;
    ornate.interactionHandler.onStageMouseMove(press(target));
    ornate.interactionHandler.onStageMouseUp(press(target));
    window.dispatchEvent(new MouseEvent("mouseup"));
  };

  const nodeCount = () => ornate.layers.main.find(() => true).length;

  it("explains every attempt to move the locked sheet, not just the first one", () => {
    const { sheet } = loadLockedBlueprint();
    const { unmount } = renderHook(() => useLockedDragHint({ current: ornate }, true), {
      wrapper: ToastProvider,
    });
    ornate.setActiveTool("SELECT");
    ornate.transformer.setSelectedNodes([sheet] as never);
    const box = ornate.transformer.findOne(".back") as Konva.Node;

    act(() => dragOn(box));
    act(() => dragOn(box));
    act(() => dragOn(box));

    expect(attempts).toHaveBeenCalledTimes(3);
    expect(screen.getAllByText(LOCKED_HINT_MESSAGE)).toHaveLength(1);
    expect(screen.getByLabelText("Shown 3 times")).toBeTruthy();
    unmount();
  });

  it("no longer draws on the locked sheet: no frozen rectangle is created", () => {
    const { pixels, box, thin } = loadLockedBlueprint();
    const wrapper = ornate.groups[SHEET];
    const drawingsBefore = wrapper.getChildren().length;
    const before = nodeCount();
    for (const tool of ["RECT", "CIRCLE", "LINE", "PATH", "TEXT"] as const) {
      ornate.setActiveTool(tool);
      for (const target of [pixels, box, thin]) dragOn(target);
    }
    expect(nodeCount()).toBe(before);
    expect(wrapper.getChildren()).toHaveLength(drawingsBefore);
    expect(attempts).toHaveBeenCalledTimes(15);
  });

  it("shows a lock badge on the locked sheet until it is unlocked", () => {
    const { sheet } = loadLockedBlueprint();
    const badges = () =>
      ornate.layers.main.getChildren((child) => child.name() === LOCK_BADGE_NAME);
    syncLockBadges(ornate.layers.main);
    expect(badges()).toHaveLength(1);
    expect(badges()[0].attrs.decorationOf).toBe(SHEET);

    executeToggleLock(ornate, [sheet]);
    syncLockBadges(ornate.layers.main);
    expect(badges()).toHaveLength(0);
    expect(JSON.stringify(ornate.export())).not.toContain(LOCK_BADGE_NAME);
  });

  it("frees everything once unlocked, and a rectangle drawn then moves with the sheet's drawings", () => {
    const { sheet, pixels, box, thin } = loadLockedBlueprint();
    executeToggleLock(ornate, [sheet]);
    const index = buildNodeIndex(ornate);
    for (const node of [sheet, box, thin]) expect(isNodeFrozen(node, index)).toBe(false);

    ornate.setActiveTool("RECT");
    dragOn(pixels);
    const drawn = ornate.transformer.nodes()[0];
    expect(drawn?.getParent()).toBe(ornate.groups[SHEET]);
    expect(isNodeFrozen(drawn, buildNodeIndex(ornate))).toBe(false);
    expect(drawn?.draggable()).toBe(true);
    expect(attempts).not.toHaveBeenCalled();
  });

  it("pastes copies of locked shapes as free shapes, never into the locked sheet", () => {
    const { box, thin } = loadLockedBlueprint();
    expect(getActionAvailability(ornate, [thin, box], "copy").enabled).toBe(true);
    executeCopy(ornate, [thin, box]);
    const pasted = executePaste(ornate);
    expect(pasted).toHaveLength(2);
    const index = buildNodeIndex(ornate);
    for (const node of pasted) {
      expect(node.getParent()).toBe(ornate.layers.main);
      expect(isNodeFrozen(node, index)).toBe(false);
    }
  });
});
