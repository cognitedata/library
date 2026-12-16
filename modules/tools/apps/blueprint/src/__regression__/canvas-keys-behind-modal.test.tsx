import { useCanvasShortcuts } from "@/Blueprint/hooks/useCanvasShortcuts";
/**
 * Keys typed inside an open Cogs modal must never reach the canvas. The modal is the real Cogs
 * component rendered through the app's compat wrapper: its DOM has no `role="dialog"`, which is
 * what let Backspace delete the selected shape and Cmd+A select every shape behind it.
 */
import { Modal } from "@/cogs-compat/legacy-modal";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";
import { isMacPlatform } from "@/ornate/shortcuts/registry";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { resetBlockingSurfacesForTests } from "@/utils/blocking-surfaces";
import { cleanup, render, renderHook, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// The real Cogs modal (MUI based) instead of the test stand-in, so the DOM is the one users get.
vi.mock("@cognite/cogs-real", async () => {
  const modal = await import(
    "../../node_modules/@cognite/cogs-core/dist/components/modal/modal.js"
  );
  return { Modal: modal.Modal };
});

function press(init: KeyboardEventInit & { key: string }, target: EventTarget): KeyboardEvent {
  const e = new KeyboardEvent("keydown", { bubbles: true, cancelable: true, ...init });
  target.dispatchEvent(e);
  return e;
}

const mod = (key: string, target: EventTarget) =>
  press({ key, ...(isMacPlatform() ? { metaKey: true } : { ctrlKey: true }) }, target);

describe("canvas keys while a Cogs modal is open", () => {
  let ornate: CogniteOrnate;
  const deleteShapes = vi.fn();

  beforeEach(() => {
    vi.clearAllMocks();
    resetBlockingSurfacesForTests();
    mountOrnateContainer("modal-keys-host");
    ornate = new CogniteOrnate({ container: "#modal-keys-host" });
    ornate.addShape([
      new Rect({ id: "a", type: "RECT", x: 0, y: 0, width: 10, height: 10 }),
      new Rect({ id: "b", type: "RECT", x: 20, y: 0, width: 10, height: 10 }),
    ]);
    ornate.history.rebase();
    ornate.transformer.setSelectedNodes([ornate.getNodeById("a")] as never);
    renderHook(() =>
      useCanvasShortcuts({
        ornateViewerRef: { current: ornate },
        isReady: true,
        canDelete: true,
        deleteShapes,
      })
    );
  });

  afterEach(() => {
    cleanup();
    ornate.destroy();
    resetBlockingSurfacesForTests();
    document.body.innerHTML = "";
  });

  const renderModal = () =>
    render(
      <Modal visible title="Share blueprint" onCancel={() => {}}>
        <p>Modal body text</p>
        <button type="button">Copy link</button>
      </Modal>
    );

  it("renders the real modal without a dialog role", () => {
    renderModal();
    const body = screen.getByText("Modal body text");
    expect(body.closest(".cogs-modal")).not.toBeNull();
    expect(body.closest('[role="dialog"]')).toBeNull();
  });

  it("Backspace inside the modal deletes nothing", () => {
    renderModal();
    press({ key: "Backspace" }, screen.getByRole("button", { name: "Copy link" }));
    press({ key: "Delete" }, screen.getByText("Modal body text"));
    expect(deleteShapes).not.toHaveBeenCalled();
  });

  it("Cmd/Ctrl+A then Backspace inside the modal leaves the canvas alone", () => {
    renderModal();
    const body = screen.getByText("Modal body text");
    expect(mod("a", body).defaultPrevented).toBe(false);
    press({ key: "Backspace" }, body);
    expect(ornate.transformer.nodes().map((n) => n.id())).toEqual(["a"]);
    expect(deleteShapes).not.toHaveBeenCalled();
  });

  it("Escape, arrows and undo inside the modal do nothing to the canvas", () => {
    renderModal();
    const button = screen.getByRole("button", { name: "Copy link" });
    const before = ornate.getNodeById("a")?.x();
    press({ key: "ArrowRight" }, button);
    expect(ornate.getNodeById("a")?.x()).toBe(before);
    expect(mod("z", button).defaultPrevented).toBe(false);
    press({ key: "Escape" }, button);
    expect(ornate.transformer.nodes().map((n) => n.id())).toEqual(["a"]);
  });

  it("keys from the page body are ignored while the modal is open, and work again after", () => {
    const { rerender } = renderModal();
    press({ key: "Backspace" }, document.body);
    expect(deleteShapes).not.toHaveBeenCalled();

    rerender(
      <Modal visible={false} title="Share blueprint" onCancel={() => {}}>
        <p>Modal body text</p>
      </Modal>
    );
    press({ key: "Backspace" }, document.body);
    expect(deleteShapes).toHaveBeenCalledTimes(1);
  });

  it("keys from the canvas itself still reach it while a surface is open", () => {
    renderModal();
    press({ key: "Backspace" }, ornate.stage.container());
    expect(deleteShapes).toHaveBeenCalledTimes(1);
  });
});
