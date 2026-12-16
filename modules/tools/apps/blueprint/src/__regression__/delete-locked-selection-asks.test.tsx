import { act, renderHook } from "@testing-library/react";
import Konva from "konva";
import type { ReactNode } from "react";
import { RecoilRoot, useRecoilValue } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { useDeleteCanvasShapes } from "@/Blueprint/hooks/useDeleteCanvasShapes";
import { pendingLockedDeleteAtom } from "@/Blueprint/state";
import { getActionAvailability } from "@/ornate/actions/availability";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";
import { mountOrnateContainer } from "@/test-utils/konva-mock";

// Toasts are not under test; the stub keeps the hook from needing the provider tree.
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast: vi.fn(() => "t"), hideToast: vi.fn() }),
}));

/**
 * Regression: selecting a locked item (or a locked sheet) and pressing Delete was blocked outright
 * with no explanation. It now asks "Delete locked items?"; Cancel deletes nothing, accepting
 * deletes as one undo step and undo brings the lock back.
 */
describe("deleting a selection that holds locked items asks first", () => {
  let ornate: CogniteOrnate;
  let sheet: Konva.Group;

  const wrapper = ({ children }: { children: ReactNode }) => <RecoilRoot>{children}</RecoilRoot>;
  const mount = () =>
    renderHook(
      () => ({
        remove: useDeleteCanvasShapes({ current: ornate }),
        pending: useRecoilValue(pendingLockedDeleteAtom),
      }),
      { wrapper }
    );
  const present = (id: string) => ornate.getNodeById(id, { silent: true }) !== undefined;

  beforeEach(() => {
    mountOrnateContainer("delete-locked");
    ornate = new CogniteOrnate({ container: "#delete-locked" });
    sheet = new Konva.Group({ id: "sheet", type: "FILE_URL", name: "FILE_URL" });
    ornate.layers.main.add(sheet);
    ornate.addShape([
      new Rect({ id: "kept", type: "RECT", groupId: "sheet", parentFileId: "sheet", x: 5, y: 5 }),
      new Rect({
        id: "locked",
        type: "RECT",
        groupId: "sheet",
        parentFileId: "sheet",
        x: 50,
        y: 5,
        locked: true,
      }),
    ]);
    ornate.history.rebase();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("Delete stays available for a locked item, so the toolbar, menu and key can reach the prompt", () => {
    const locked = ornate.getNodeById("locked") as Konva.Node;
    expect(getActionAvailability(ornate, [locked], "delete").enabled).toBe(true);
    expect(getActionAvailability(ornate, [locked], "cut").enabled).toBe(false);
  });

  it("Cancel keeps everything; accepting deletes the locked item in one step that undo reverses", () => {
    const { result } = mount();
    const locked = ornate.getNodeById("locked") as Konva.Node;
    act(() => result.current.remove([locked]));
    expect(result.current.pending).toMatchObject({ lockedCount: 1 });
    expect(present("locked")).toBe(true);
    expect(ornate.history.getState().undoDepth).toBe(0);

    act(() => result.current.pending?.confirm());
    expect(present("locked")).toBe(false);
    expect(present("kept")).toBe(true);
    expect(ornate.history.getState().undoDepth).toBe(1);

    act(() => ornate.history.undo());
    expect(ornate.getNodeById("locked")?.attrs.locked).toBe(true);
  });

  it("asks for a locked sheet and takes its items with it once accepted", () => {
    sheet.setAttr("locked", true);
    ornate.history.rebase();
    const { result } = mount();
    act(() => result.current.remove([sheet]));
    expect(result.current.pending).toMatchObject({ lockedSheetCount: 1, lockedCount: 1 });
    expect(present("sheet")).toBe(true);

    act(() => result.current.pending?.confirm());
    expect(present("sheet")).toBe(false);
    expect(present("locked")).toBe(false);
    expect(present("kept")).toBe(false);
    expect(ornate.history.getState().undoDepth).toBe(1);
  });
});
