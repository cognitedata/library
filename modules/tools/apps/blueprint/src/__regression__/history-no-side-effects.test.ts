import { mountOrnateContainer } from "@/test-utils/konva-mock";
import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// PDF rasterizer requires canvas/PDF.js; stubbed to keep history execution tests fast and headless.
vi.mock("@/ornate/shapes/file-url/pdf-to-image", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/ornate/shapes/file-url/pdf-to-image")>();
  return {
    ...actual,
    pdfToImage: vi.fn(),
    pdfRegionToImage: vi.fn(),
    releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined),
  };
});

import { clearClipboard } from "@/ornate/actions/clipboard";
import {
  executeArrange,
  executeCopy,
  executeNudge,
  executePaste,
  executeToggleLock,
} from "@/ornate/actions/execute";
import { applyStyleToNodes } from "@/ornate/actions/style";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import { CogniteOrnate } from "@/ornate/ornate";
import { FileURL, Rect } from "@/ornate/shapes";
import { pdfToImage } from "@/ornate/shapes/file-url/pdf-to-image";

/**
 * Undo/redo must only move the canvas between recorded states: for every labelled user action,
 * undo restores the export from before it, redo restores the export from after it, the action is
 * exactly one step, and system saves (load, hydration, history itself) record nothing.
 */

describe("canvas history has no side effects", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    vi.mocked(pdfToImage).mockResolvedValue({
      image: Object.assign(new Image(), { width: 100, height: 100 }),
      pdf: { numPages: 1 } as never,
      injectedStyleEls: [],
      rasterWidth: 100,
      rasterHeight: 100,
      unscaledPageWidth: 100,
      unscaledPageHeight: 100,
    });
    mountOrnateContainer("history-side-effects-host");
    ornate = new CogniteOrnate({ container: "#history-side-effects-host" });
    ornate.registerFileUrlExplodeMerge({
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
    });
    clearClipboard();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    clearClipboard();
    vi.clearAllMocks();
  });

  const node = (id: string) => ornate.getNodeById(id, { silent: true }) as Konva.Node;
  const rect = (id: string, x = 0, attrs: Record<string, unknown> = {}) =>
    new Rect({ id, x, y: 0, width: 40, height: 40, userGenerated: true, ...attrs });
  // Selecting a shape (undo selects what it touched) makes it draggable: runtime state that history
  // itself ignores, so it is not part of "the canvas content" compared here.
  const withoutRuntime = (value: unknown): unknown => {
    if (Array.isArray(value)) return value.map(withoutRuntime);
    if (value && typeof value === "object") {
      return Object.fromEntries(
        Object.entries(value)
          .filter(([k]) => k !== "draggable")
          .map(([k, v]) => [k, withoutRuntime(v)])
      );
    }
    return value;
  };
  const snapshot = () => withoutRuntime(ornate.export());

  const document_ = (id: string, x = 0) =>
    new FileURL({
      id,
      type: "FILE_URL",
      name: "FILE_URL",
      x,
      y: 0,
      width: 200,
      height: 150,
      mimeType: "pdf",
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
    });

  /** A canvas with two rectangles and a document, as the base state of every case. */
  const baseline = () => {
    ornate.addShape([rect("a", 0), rect("b", 100), document_("doc-1", 300)]);
    ornate.history.rebase();
  };

  const cases: Array<{ name: string; label: string; run: () => void }> = [
    {
      name: "draw",
      label: HISTORY_LABELS.drawRect,
      run: () => {
        ornate.addShape([rect("new", 500)]);
        ornate.emitSaveEvent({ history: HISTORY_LABELS.drawRect });
      },
    },
    {
      name: "move",
      label: HISTORY_LABELS.move,
      run: () => {
        node("a").x(77);
        ornate.emitSaveEvent({ history: HISTORY_LABELS.move });
      },
    },
    {
      name: "resize",
      label: HISTORY_LABELS.transform,
      run: () => {
        node("a").width(90);
        node("a").scaleX(1.5);
        ornate.emitSaveEvent({ history: HISTORY_LABELS.transform });
      },
    },
    {
      name: "nudge",
      label: HISTORY_LABELS.nudge,
      run: () => {
        expect(executeNudge(ornate, [node("a")], 10, 0)).toBe(true);
      },
    },
    {
      name: "style",
      label: HISTORY_LABELS.style,
      run: () => {
        expect(applyStyleToNodes(ornate, [node("a")], { fill: "#123456" })).toBe(1);
      },
    },
    {
      name: "delete",
      label: HISTORY_LABELS.delete,
      run: () => {
        node("b").destroy();
        ornate.emitSaveEvent({ history: HISTORY_LABELS.delete });
      },
    },
    {
      name: "paste",
      label: HISTORY_LABELS.paste,
      run: () => {
        executeCopy(ornate, [node("a")]);
        expect(executePaste(ornate)).toHaveLength(1);
      },
    },
    {
      name: "arrange",
      label: "Bring to front",
      run: () => {
        const result = executeArrange(ornate, [node("a")], "front");
        expect(result.changed).toBe(true);
      },
    },
    {
      name: "lock",
      label: HISTORY_LABELS.lock,
      run: () => {
        expect(executeToggleLock(ornate, [node("doc-1")])).toBe(true);
      },
    },
    {
      name: "batched time-series add",
      label: "Add time series",
      run: () => {
        ornate.history.beginBatch("Add time series");
        for (let i = 0; i < 3; i++) {
          ornate.addShape([rect(`ts-${i}`, 600 + i * 50, { name: "ts" })]);
          ornate.emitSaveEvent({ history: "Add time series" });
        }
        expect(ornate.history.endBatch()).toBe(true);
      },
    },
  ];

  it.each(cases)("$name: undo restores the previous export, redo the next", ({ label, run }) => {
    baseline();
    const before = snapshot();
    run();
    const after = snapshot();
    expect(after).not.toEqual(before);
    expect(ornate.history.getState().undoLabel).toBe(label);

    ornate.history.undo();
    expect(snapshot()).toEqual(before);
    // One step per action: nothing left under it, and redo is available.
    expect(ornate.history.canUndo).toBe(false);
    expect(ornate.history.canRedo).toBe(true);

    ornate.history.redo();
    expect(snapshot()).toEqual(after);
    expect(ornate.history.canRedo).toBe(false);

    // And the round trip can be repeated without drifting.
    ornate.history.undo();
    ornate.history.redo();
    expect(snapshot()).toEqual(after);
  });

  it("system saves record no step", () => {
    baseline();
    node("a").x(5);
    ornate.emitSaveEvent();
    ornate.emitSaveEvent({ source: "history" });
    expect(ornate.history.canUndo).toBe(false);
  });

  it("a read-only canvas can neither record nor undo anything", () => {
    baseline();
    node("a").x(5);
    ornate.emitSaveEvent({ history: HISTORY_LABELS.move });
    const edited = snapshot();
    ornate.readOnly = true;
    ornate.history.refresh();
    expect(ornate.history.canUndo).toBe(false);
    ornate.history.undo();
    expect(snapshot()).toEqual(edited);
  });

  it("undo never moves a locked document's content", () => {
    baseline();
    node("doc-1").setAttr("locked", true);
    ornate.history.rebase();
    node("a").x(5);
    ornate.emitSaveEvent({ history: HISTORY_LABELS.move });
    ornate.history.undo();
    expect(node("doc-1").attrs.locked).toBe(true);
    expect(node("a").x()).toBe(0);
  });

  it("loading a blueprint is not undoable", () => {
    baseline();
    ornate.load(snapshot() as never, { fileUrl: ornate.getFileUrlExplodeMerge() });
    expect(ornate.history.canUndo).toBe(false);
  });
});
