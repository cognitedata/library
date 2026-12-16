import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { act, renderHook } from "@testing-library/react";
import Konva from "konva";
import type { ReactNode } from "react";
import { RecoilRoot, useRecoilValue } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { pendingLockedDeleteAtom, pinnedAssetCardsAtom } from "@/Blueprint/state";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";

import { useDeleteCanvasShapes } from "./useDeleteCanvasShapes";

const showToast = vi.fn((_toast: Record<string, any>) => "toast-1");
const hideToast = vi.fn();
// Consumed via direct hook import; stubbed to assert toast notifications without full toast UI.
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast, hideToast }),
}));

describe("useDeleteCanvasShapes", () => {
  let ornate: CogniteOrnate;
  const onShapesDeleted = vi.fn();

  const wrapper = ({ children }: { children: ReactNode }) => (
    <RecoilRoot
      initializeState={({ set }) =>
        set(pinnedAssetCardsAtom, [
          { shapeId: "a", assetId: 1 },
          { shapeId: "other", assetId: 2 },
        ] as never)
      }
    >
      {children}
    </RecoilRoot>
  );

  const mount = () =>
    renderHook(
      () => ({
        remove: useDeleteCanvasShapes({ current: ornate }, onShapesDeleted),
        pinned: useRecoilValue(pinnedAssetCardsAtom),
        pending: useRecoilValue(pendingLockedDeleteAtom),
      }),
      { wrapper }
    );

  beforeEach(() => {
    vi.clearAllMocks();
    mountOrnateContainer("delete-host");
    ornate = new CogniteOrnate({ container: "#delete-host" });
    ornate.addShape([
      new Rect({ id: "a", x: 0, y: 0, width: 10, height: 10 }),
      new Rect({ id: "b", x: 20, y: 0, width: 10, height: 10 }),
    ]);
    ornate.history.rebase();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("deletes instantly (no confirm), closes pinned cards, notifies, and toasts with Undo", () => {
    const { result } = mount();
    act(() => result.current.remove([ornate.getNodeById("a")!]));

    expect(ornate.getNodeById("a", { silent: true })).toBeUndefined();
    expect(ornate.getNodeById("b", { silent: true })).toBeDefined();
    expect(result.current.pinned.map((c) => c.shapeId)).toEqual(["other"]);
    expect(onShapesDeleted).toHaveBeenCalledWith(new Set(["a"]));

    expect(showToast).toHaveBeenCalledTimes(1);
    const toast = showToast.mock.calls[0][0];
    expect(toast.title).toBe("Deleted 1 item");
    expect(toast.variant).toBe("delete");
    expect(toast.message).toBeUndefined();
    act(() => toast.action.onClick());
    expect(ornate.getNodeById("a", { silent: true })).toBeDefined();
  });

  it("is one undo step for a multi-delete, labelled Delete", () => {
    const { result } = mount();
    act(() => result.current.remove([ornate.getNodeById("a")!, ornate.getNodeById("b")!]));
    expect(showToast.mock.calls[0][0].title).toBe("Deleted 2 items");
    expect(ornate.history.getState().undoLabel).toBe("Delete");
    act(() => ornate.history.undo());
    expect(ornate.getNodeById("a", { silent: true })).toBeDefined();
    expect(ornate.getNodeById("b", { silent: true })).toBeDefined();
  });

  it("asks before deleting a locked item, and keeps it until the user accepts", () => {
    ornate.getNodeById("a")!.setAttr("locked", true);
    const { result } = mount();
    act(() => result.current.remove([ornate.getNodeById("a")!]));
    expect(ornate.getNodeById("a", { silent: true })).toBeDefined();
    expect(result.current.pending).toMatchObject({ lockedCount: 1, sheetCount: 0 });
    expect(onShapesDeleted).not.toHaveBeenCalled();
    expect(showToast).not.toHaveBeenCalled();
    expect(ornate.history.getState().undoDepth).toBe(0);
  });

  describe("accepting the locked-items dialog", () => {
    const openFor = (ids: string[]) => {
      ornate.getNodeById("a")!.setAttr("locked", true);
      const nodes = ids.map((id) => ornate.getNodeById(id)!);
      ornate.transformer.setSelectedNodes(nodes as never);
      const view = mount();
      act(() => view.result.current.remove(nodes));
      return view;
    };

    it("deletes when the selection is unchanged", () => {
      const { result } = openFor(["a"]);
      act(() => result.current.pending?.confirm());
      expect(ornate.getNodeById("a", { silent: true })).toBeUndefined();
    });

    it("deletes nothing when the selection changed while the dialog was open", () => {
      const { result } = openFor(["a"]);
      ornate.transformer.setSelectedNodes([ornate.getNodeById("b")!] as never);
      act(() => result.current.pending?.confirm());
      expect(ornate.getNodeById("a", { silent: true })).toBeDefined();
      expect(ornate.getNodeById("b", { silent: true })).toBeDefined();
      expect(ornate.history.getState().undoDepth).toBe(0);
    });

    it("leaves out items that are already gone", () => {
      const { result } = openFor(["a", "b"]);
      ornate.getNodeById("b")!.destroy();
      act(() => result.current.pending?.confirm());
      expect(ornate.getNodeById("a", { silent: true })).toBeUndefined();
    });
  });

  it("counts everything removed, with thousands separators", () => {
    const hosted = Array.from(
      { length: 1200 },
      (_, i) => new Rect({ id: `h${i}`, x: 0, y: 0, width: 1, height: 1, parentAssetShapeId: "a" })
    );
    ornate.addShape(hosted);
    ornate.history.rebase();
    const { result } = mount();
    act(() => result.current.remove([ornate.getNodeById("a")!]));
    expect(showToast.mock.calls[0][0].title).toBe(`Deleted ${(1201).toLocaleString()} items`);
  });

  describe("toast follows its undo step", () => {
    const deleteA = () => {
      const { result } = mount();
      act(() => result.current.remove([ornate.getNodeById("a")!]));
    };

    it("hides when the toast's Undo is used", () => {
      deleteA();
      expect(hideToast).not.toHaveBeenCalled();
      act(() => showToast.mock.calls[0][0].action.onClick());
      expect(hideToast).toHaveBeenCalledWith("toast-1");
    });

    it("hides when the delete is undone any other way (toolbar, Cmd+Z)", () => {
      deleteA();
      act(() => ornate.history.undo());
      expect(hideToast).toHaveBeenCalledTimes(1);
      expect(hideToast).toHaveBeenCalledWith("toast-1");
    });

    it("is shown again, with its Undo action, when the delete is redone", () => {
      deleteA();
      act(() => ornate.history.undo());
      expect(showToast).toHaveBeenCalledTimes(1);

      act(() => ornate.history.redo());
      expect(showToast).toHaveBeenCalledTimes(2);
      const toast = showToast.mock.calls[1][0];
      expect(toast.title).toBe("Deleted 1 item");
      expect(toast.variant).toBe("delete");

      act(() => toast.action.onClick());
      expect(ornate.getNodeById("a", { silent: true })).toBeDefined();
      expect(hideToast).toHaveBeenCalledTimes(2);
    });

    it("stays when another step is added", () => {
      deleteA();
      ornate.getNodeById("b")!.setAttr("x", 99);
      act(() => ornate.emitSaveEvent({ history: "Move" }));
      expect(hideToast).not.toHaveBeenCalled();
    });

    it("stops watching once a newer delete toast replaces it", () => {
      const { result } = mount();
      act(() => result.current.remove([ornate.getNodeById("a")!]));
      act(() => result.current.remove([ornate.getNodeById("b")!]));
      act(() => ornate.history.undo());
      expect(hideToast).toHaveBeenCalledTimes(1);
      act(() => ornate.history.undo());
      expect(hideToast).toHaveBeenCalledTimes(1);
    });
  });

  it("Cut uses its own label and can skip the toast", () => {
    const { result } = mount();
    act(() =>
      result.current.remove([ornate.getNodeById("b")!], { historyLabel: "Cut", toast: false })
    );
    expect(showToast).not.toHaveBeenCalled();
    expect(ornate.history.getState().undoLabel).toBe("Cut");
  });

  describe("when the delete would take locked items with it", () => {
    beforeEach(() => {
      ornate.addShape([
        new Rect({
          id: "locked-chip",
          x: 0,
          y: 0,
          width: 1,
          height: 1,
          parentAssetShapeId: "a",
          locked: true,
        }),
        new Rect({ id: "free-chip", x: 0, y: 0, width: 1, height: 1, parentAssetShapeId: "a" }),
      ]);
      ornate.history.rebase();
    });
    const present = (id: string) => ornate.getNodeById(id, { silent: true }) !== undefined;

    it("asks first and deletes nothing until the user accepts", () => {
      const { result } = mount();
      act(() => result.current.remove([ornate.getNodeById("a")!]));
      expect(present("a")).toBe(true);
      expect(present("locked-chip")).toBe(true);
      expect(result.current.pending).toMatchObject({ lockedCount: 1, sheetCount: 0 });
      expect(showToast).not.toHaveBeenCalled();
      expect(ornate.history.getState().undoDepth).toBe(0);
    });

    it("deletes everything as one undo step once accepted", () => {
      const { result } = mount();
      act(() => result.current.remove([ornate.getNodeById("a")!]));
      act(() => result.current.pending?.confirm());
      expect(present("a")).toBe(false);
      expect(present("locked-chip")).toBe(false);
      expect(present("free-chip")).toBe(false);
      expect(ornate.history.getState().undoDepth).toBe(1);
      act(() => ornate.history.undo());
      expect(present("locked-chip")).toBe(true);
      expect(present("a")).toBe(true);
    });

    it("does not ask when no locked item is involved", () => {
      const { result } = mount();
      act(() => result.current.remove([ornate.getNodeById("b")!]));
      expect(result.current.pending).toBeNull();
      expect(present("b")).toBe(false);
    });

    it("runs a Cut's copy only after the user accepted", () => {
      const beforeDelete = vi.fn();
      const { result } = mount();
      act(() =>
        result.current.remove([ornate.getNodeById("a")!], {
          historyLabel: "Cut",
          toast: false,
          beforeDelete,
        })
      );
      expect(beforeDelete).not.toHaveBeenCalled();
      act(() => result.current.pending?.confirm());
      expect(beforeDelete).toHaveBeenCalledTimes(1);
      expect(present("a")).toBe(false);
    });
  });
  describe("when the selection itself holds locked items", () => {
    const present = (id: string) => ornate.getNodeById(id, { silent: true }) !== undefined;

    it("Cancel deletes nothing; accepting deletes the locked item as one undo step that restores its lock", () => {
      ornate.getNodeById("a")!.setAttr("locked", true);
      ornate.history.rebase();
      const { result } = mount();
      act(() => result.current.remove([ornate.getNodeById("a")!, ornate.getNodeById("b")!]));
      expect(present("a") && present("b")).toBe(true);
      act(() => result.current.pending?.confirm());
      expect(present("a") || present("b")).toBe(false);
      expect(ornate.history.getState().undoDepth).toBe(1);
      expect(showToast.mock.calls[0][0].title).toBe("Deleted 2 items");
      act(() => ornate.history.undo());
      expect(ornate.getNodeById("a")!.attrs.locked).toBe(true);
      expect(present("b")).toBe(true);
    });

    it("asks for a locked sheet and names it", () => {
      const sheet = new Konva.Group({ id: "sheet", type: "FILE_URL", locked: true });
      ornate.layers.main.add(sheet);
      ornate.history.rebase();
      const { result } = mount();
      act(() => result.current.remove([sheet]));
      expect(result.current.pending).toMatchObject({ sheetCount: 1, lockedSheetCount: 1 });
      expect(sheet.getParent()).not.toBeNull();
      act(() => result.current.pending?.confirm());
      expect(ornate.getNodeById("sheet", { silent: true })).toBeUndefined();
    });

    it("does not ask for an unlocked selection", () => {
      const { result } = mount();
      act(() => result.current.remove([ornate.getNodeById("b")!]));
      expect(result.current.pending).toBeNull();
    });
  });
});
