import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { act, fireEvent, render, screen } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";

import { UndoRedoButtons } from "./undo-redo-buttons";

// Third-party UI library; a stub renders plain elements so the test can query them.
vi.mock("@cognite/cogs.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@cognite/cogs.js")>();
  return {
    ...actual,
    Tooltip: ({
      children,
      content,
      position,
      nowrap,
    }: {
      children?: ReactNode;
      content?: string;
      position?: string;
      nowrap?: boolean;
    }) => (
      <div data-tip={content} data-position={position} data-nowrap={String(Boolean(nowrap))}>
        {children}
      </div>
    ),
  };
});

describe("UndoRedoButtons", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("undo-host");
    ornate = new CogniteOrnate({ container: "#undo-host" });
    ornate.history.rebase();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const button = (name: RegExp) => screen.getByRole("button", { name }) as HTMLButtonElement;

  it("starts disabled and follows the history", () => {
    render(<UndoRedoButtons history={ornate.history} />);
    expect(button(/undo/i).disabled).toBe(true);
    expect(button(/redo/i).disabled).toBe(true);

    act(() => {
      ornate.addShape([new Rect({ id: "a", x: 0, y: 0, width: 10, height: 10 })]);
      ornate.emitSaveEvent({ history: "Draw" });
    });
    expect(button(/undo/i).disabled).toBe(false);

    fireEvent.click(button(/undo/i));
    expect(ornate.getNodeById("a", { silent: true })).toBeUndefined();
    expect(button(/undo/i).disabled).toBe(true);
    expect(button(/redo/i).disabled).toBe(false);

    fireEvent.click(button(/redo/i));
    expect(ornate.getNodeById("a", { silent: true })).toBeDefined();
  });

  const tipOf = (name: RegExp) => button(name).closest("[data-tip]") as HTMLElement;

  it("tooltips say there is nothing to undo / redo when empty, to the right, one line", () => {
    render(<UndoRedoButtons history={ornate.history} />);
    for (const [name, text] of [
      [/undo/i, "Nothing to undo"],
      [/redo/i, "Nothing to redo"],
    ] as const) {
      const tip = tipOf(name);
      expect(tip.dataset.tip).toBe(text);
      expect(tip.dataset.position).toBe("right");
      expect(tip.dataset.nowrap).toBe("true");
    }
  });

  it("tooltips name the step with its shortcut when available", () => {
    render(<UndoRedoButtons history={ornate.history} />);
    act(() => {
      ornate.addShape([new Rect({ id: "a", x: 0, y: 0, width: 10, height: 10 })]);
      ornate.emitSaveEvent({ history: "Draw" });
    });
    expect(tipOf(/undo/i).dataset.tip).toMatch(/^Undo draw \(.*Z\)$/);
    expect(tipOf(/redo/i).dataset.tip).toBe("Nothing to redo");
  });
});
